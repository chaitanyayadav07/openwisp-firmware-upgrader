import logging
import random
from datetime import timedelta
from decimal import Decimal
from functools import partial
from pathlib import Path

import jsonschema
import swapper
from celery.exceptions import SoftTimeLimitExceeded
from django.conf import settings
from django.core.exceptions import ObjectDoesNotExist, ValidationError
from django.core.validators import MaxValueValidator
from django.db import models, transaction
from django.db.models import Q
from django.utils import timezone
from django.utils.functional import cached_property
from django.utils.translation import gettext_lazy as _
from django.utils.translation import ngettext
from kombu.exceptions import OperationalError
from openwisp_notifications.signals import notify
from private_storage.fields import PrivateFileField

from openwisp_controller.connection.exceptions import NoWorkingDeviceConnectionError
from openwisp_users.mixins import ShareableOrgMixin
from openwisp_utils.base import TimeStampedEditableModel

from .. import settings as app_settings
from ..constants import (
    DEACTIVATED_DEVICE_FIRMWARE_ERROR,
    DEACTIVATED_DEVICE_UPGRADE_OPERATION_ERROR,
)
from ..exceptions import (
    FirmwareUpgradeOptionsException,
    ReconnectionFailed,
    RecoverableFailure,
    UpgradeAborted,
    UpgradeCancelled,
    UpgradeNotNeeded,
)
from ..hardware import (
    FIRMWARE_IMAGE_MAP,
    FIRMWARE_IMAGE_TYPE_CHOICES,
    REVERSE_FIRMWARE_IMAGE_MAP,
)
from ..signals import firmware_upgrader_log_updated
from ..swapper import get_model_name, load_model
from ..tasks import (
    batch_upgrade_operation,
    create_all_device_firmwares,
    create_device_firmware,
    retry_pending_upgrade,
    upgrade_firmware,
)
from ..utils import (
    UpgradeProgress,
    escape_notification_message,
    get_upgrader_class_for_device,
    get_upgrader_class_from_device_connection,
    get_upgrader_schema_for_device,
)

logger = logging.getLogger(__name__)
PROGRESS_MIN = 0
PROGRESS_MAX = 100


def lock_category(category_id):
    load_model("Category").objects.select_for_update().filter(pk=category_id).first()


class UpgradeOptionsMixin(models.Model):
    upgrade_options = models.JSONField(default=dict, blank=True)

    class Meta:
        abstract = True

    def validate_upgrade_options(self):
        if not self.upgrade_options:
            return
        try:
            upgrader_class = self.upgrader_class
        except ObjectDoesNotExist:
            raise ValidationError(
                _("No related connection or credentials found for this device.")
            )
        if not getattr(upgrader_class, "SCHEMA"):
            raise ValidationError(
                _("Using upgrade options is not allowed with this upgrader.")
            )
        try:
            upgrader_class.validate_upgrade_options(self.upgrade_options)
        except jsonschema.ValidationError:
            raise ValidationError("The upgrade options are invalid")
        except FirmwareUpgradeOptionsException as error:
            raise ValidationError(*error.args)

    def clean(self):
        super().clean()
        self.validate_upgrade_options()


class StatusTrackingMixin:
    @classmethod
    def from_db(cls, db, field_names, values, **kwargs):
        instance = super().from_db(db, field_names, values, **kwargs)
        if "status" in field_names:
            instance._previous_status = instance.status
        return instance


class AbstractCategory(ShareableOrgMixin, TimeStampedEditableModel):
    name = models.CharField(max_length=64, db_index=True)
    description = models.TextField(blank=True)

    def __str__(self):
        return self.name

    class Meta:
        abstract = True
        verbose_name = _("Firmware Category")
        verbose_name_plural = _("Firmware Categories")
        unique_together = ("name", "organization")


class AbstractBuild(TimeStampedEditableModel):
    category = models.ForeignKey(
        get_model_name("Category"),
        on_delete=models.CASCADE,
        verbose_name=_("firmware category"),
        help_text=_(
            "if you have different firmware types "
            "eg: (BGP routers, wifi APs, DSL gateways) "
            "create a category for each."
        ),
    )
    version = models.CharField(max_length=32, db_index=True)
    os = models.CharField(
        _("OS identifier"),
        max_length=64,
        blank=True,
        null=True,
        help_text=_(
            "OS identifier as presented by the device, "
            "used to automatically recognize the firmware "
            "image used by new devices that register "
            "into the system"
        ),
    )
    changelog = models.TextField(
        _("change log"),
        blank=True,
        help_text=_(
            "descriptive text indicating what "
            "has changed since the previous "
            "version, if applicable"
        ),
    )

    class Meta:
        abstract = True
        verbose_name = _("Firmware Build")
        verbose_name_plural = _("Firmware Builds")
        unique_together = ("category", "version")
        ordering = ("-created",)

    def __str__(self):
        try:
            return f"{self.category} v{self.version}"
        except ObjectDoesNotExist:
            return super().__str__()

    def clean(self):
        # Make sure that ('category__organization', 'os') is unique too
        try:
            category = self.category
        except ObjectDoesNotExist:
            return
        if not self.os:
            return
        if (
            load_model("Build")
            .objects.filter(category__organization=category.organization, os=self.os)
            .exclude(pk=self.pk)
            .exists()
        ):
            raise ValidationError(
                {
                    "os": _(
                        f'A build with this OS identifier ("{self.os}") and '
                        f'organization ("{category.organization}") already exists'
                    )
                }
            )

    def batch_upgrade(
        self,
        firmwareless,
        upgrade_options=None,
        group=None,
        location=None,
        is_persistent=True,
        scheduled_at=None,
        initiated_by=None,
    ):
        upgrade_options = upgrade_options or {}
        firmwareless = bool(firmwareless)
        # Check if there are any devices to upgrade with the given filters
        dry_run_result = load_model("BatchUpgradeOperation").dry_run(
            build=self, group=group, location=location
        )
        # If no devices match the filters, don't start the upgrade
        if not (
            dry_run_result["device_firmwares"].exists()
            or (firmwareless and dry_run_result["devices"].exists())
        ):
            raise ValidationError(
                _(
                    "No devices found matching the specified filters. "
                    "Please adjust your group and/or location filters."
                )
            )
        batch = load_model("BatchUpgradeOperation")(
            build=self,
            upgrade_options=upgrade_options,
            group=group,
            location=location,
            is_persistent=is_persistent,
            firmwareless=firmwareless,
            scheduled_at=scheduled_at,
            initiated_by=initiated_by,
            status="scheduled" if scheduled_at else "idle",
        )
        with transaction.atomic():
            lock_category(self.category_id)
            batch.full_clean()
            batch.save()
        if scheduled_at:
            return batch
        transaction.on_commit(
            partial(batch_upgrade_operation.delay, batch.pk, firmwareless)
        )
        return batch

    def _find_related_device_firmwares(
        self, select_devices=False, group=None, location=None
    ):
        """
        Returns all the DeviceFirmware objects related to the firmware
        category of this build that have not been installed yet
        """
        related = ["image"]
        if select_devices:
            related.append("device")
        device_firmware = (
            load_model("DeviceFirmware")
            .objects.filter(image__build__category=self.category)
            .exclude(image__build=self)
            .select_related(*related)
        )
        if group:
            device_firmware = device_firmware.filter(device__group=group)
        if location:
            device_firmware = device_firmware.filter(device__location=location)
        return device_firmware


class AbstractFirmwareImage(TimeStampedEditableModel):
    build = models.ForeignKey(
        get_model_name("Build"),
        on_delete=models.CASCADE,
        verbose_name=_("firmware build"),
    )
    type = models.CharField(
        _("image type"),
        max_length=64,
        db_index=True,
        choices=FIRMWARE_IMAGE_TYPE_CHOICES,
    )
    file = PrivateFileField(
        _("file"),
        upload_to=app_settings.FIRMWARE_IMAGE_UPLOAD_PATH,
        blank=True,
        null=True,
        max_length=255,
    )

    class Meta:
        abstract = True
        verbose_name = _("Firmware Image")
        verbose_name_plural = _("Firmware Images")
        unique_together = ("build", "type")

    def __str__(self):
        try:
            return f"{self.build} ({self.get_type_display()})"
        except ObjectDoesNotExist:
            return super().__str__()

    def clean(self):
        try:
            build = self.build
        except ObjectDoesNotExist:
            return
        if (
            self.type
            and self.file
            and not self.file.name.endswith(FIRMWARE_IMAGE_MAP[self.type])
        ):
            raise ValidationError(
                {
                    "file": _(
                        f'Image type is "{self.get_type_display()}", '
                        f'file extension must be "{FIRMWARE_IMAGE_MAP[self.type]}"'
                    )
                }
            )

    @cached_property
    def filename(self):
        return Path(self.file.name).name


class AbstractDeviceFirmware(TimeStampedEditableModel):
    device = models.OneToOneField(
        swapper.get_model_name("config", "Device"),
        on_delete=models.CASCADE,
        related_name="firmware",
        verbose_name=_("device"),
    )
    image = models.ForeignKey(
        get_model_name("FirmwareImage"),
        on_delete=models.CASCADE,
        verbose_name=_("firmware image"),
        blank=True,
        null=True,
    )

    class Meta:
        abstract = True
        verbose_name = _("Device Firmware")
        verbose_name_plural = _("Device Firmwares")

    def __str__(self):
        try:
            return f"{self.device} - {self.image}"
        except ObjectDoesNotExist:
            return super().__str__()

    @classmethod
    def create_for_device(cls, device, image=None):
        if not device.os:
            return None
        if not image:
            FirmwareImage = load_model("FirmwareImage")
            image = (
                FirmwareImage.objects.filter(build__os=device.os)
                .select_related("build")
                .first()
            )
        if image:
            device_firmware, _ = cls.objects.get_or_create(
                device=device, defaults={"image": image}
            )
            return device_firmware
        return None

    def upgrade(
        self,
        image,
        upgrade_options=None,
        is_persistent=True,
        scheduled_at=None,
        batch=None,
        initiated_by=None,
    ):
        if not self.device.is_active:
            raise ValidationError(DEACTIVATED_DEVICE_FIRMWARE_ERROR)
        upgrade_options = upgrade_options or {}
        operation = load_model("UpgradeOperation")(
            device_firmware=self,
            image=image,
            upgrade_options=upgrade_options,
            is_persistent=is_persistent,
            scheduled_at=scheduled_at,
            batch=batch,
            initiated_by=initiated_by,
            status="scheduled" if scheduled_at else "idle",
        )
        operation.full_clean()
        operation.save()
        if scheduled_at:
            return operation
        transaction.on_commit(partial(upgrade_firmware.delay, operation.pk))
        return operation


class AbstractUpgradeOperation(UpgradeOptionsMixin, StatusTrackingMixin, TimeStampedEditableModel):
    STATUS_CHOICES = (
        ("idle", _("idle")),
        ("scheduled", _("scheduled")),
        ("in-progress", _("in progress")),
        ("cancelled", _("cancelled")),
        ("failed", _("failed")),
        ("success", _("success")),
    )
    device_firmware = models.ForeignKey(
        get_model_name("DeviceFirmware"),
        on_delete=models.CASCADE,
        related_name="operations",
        verbose_name=_("device firmware"),
    )
    image = models.ForeignKey(
        get_model_name("FirmwareImage"),
        on_delete=models.CASCADE,
        verbose_name=_("firmware image"),
    )
    status = models.CharField(
        _("status"),
        max_length=16,
        choices=STATUS_CHOICES,
        default="idle",
        db_index=True,
    )
    progress = models.PositiveSmallIntegerField(
        _("progress"),
        default=PROGRESS_MIN,
        validators=[MaxValueValidator(PROGRESS_MAX)],
    )
    log = models.TextField(_("log"), blank=True)
    is_persistent = models.BooleanField(
        _("preserve settings"),
        default=True,
        help_text=_("Keep device configuration across the upgrade."),
    )
    batch = models.ForeignKey(
        get_model_name("BatchUpgradeOperation"),
        on_delete=models.CASCADE,
        blank=True,
        null=True,
        related_name="operations",
        verbose_name=_("batch upgrade operation"),
    )
    scheduled_at = models.DateTimeField(
        _("scheduled at"),
        blank=True,
        null=True,
        help_text=_("Date and time when the operation is scheduled to run."),
    )
    initiated_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        blank=True,
        null=True,
        verbose_name=_("initiated by"),
    )
    retry_count = models.PositiveIntegerField(
        _("retry count"),
        default=0,
        help_text=_("Number of times the operation has been retried."),
    )
    next_retry_at = models.DateTimeField(
        _("next retry at"),
        blank=True,
        null=True,
        help_text=_("Timestamp when the next retry should be attempted."),
    )

    class Meta:
        abstract = True
        verbose_name = _("Upgrade Operation")
        verbose_name_plural = _("Upgrade Operations")
        ordering = ("-created",)

    def __str__(self):
        try:
            return f"{self.device_firmware.device} - {self.image}"
        except ObjectDoesNotExist:
            return super().__str__()

    @cached_property
    def upgrader_class(self):
        return get_upgrader_class_for_device(self.device_firmware.device)

    def clean(self):
        super().clean()
        if (
            not self._state.adding
            and self._previous_status != self.status
            and self.status == "cancelled"
            and self._previous_status != "scheduled"
        ):
            raise ValidationError(
                _("Only scheduled upgrade operations can be cancelled.")
            )
        if hasattr(self, "device_firmware") and not self.device_firmware.device.is_active:
            raise ValidationError(DEACTIVATED_DEVICE_UPGRADE_OPERATION_ERROR)

    def log_line(self, line, update_fields=None):
        if self.log:
            self.log += f"\n{line}"
        else:
            self.log = f"{line}"
        fields = ["log", "modified"]
        if update_fields:
            fields = list(set(fields + update_fields))
        self.save(update_fields=fields)
        firmware_upgrader_log_updated.send(sender=self.__class__, instance=self)

    def update_progress(self, progress):
        self.progress = progress
        self.save(update_fields=["progress", "modified"])

    def upgrade(self, recoverable=False):
        if self.status in ["success", "cancelled"]:
            return
        self.status = "in-progress"
        self.save(update_fields=["status", "modified"])
        upgrader_class = self.upgrader_class
        upgrader = upgrader_class(
            operation=self,
            progress_callback=self.update_progress,
            log_callback=self.log_line,
        )
        try:
            upgrader.upgrade()
            self.status = "success"
            self.progress = PROGRESS_MAX
            self.save(update_fields=["status", "progress", "modified"])
            self.device_firmware.image = self.image
            self.device_firmware.save(update_fields=["image", "modified"])
        except UpgradeNotNeeded as e:
            self.status = "success"
            self.progress = PROGRESS_MAX
            self.log_line(str(e), update_fields=["status", "progress", "modified"])
        except UpgradeCancelled:
            self.status = "cancelled"
            self.save(update_fields=["status", "modified"])
        except UpgradeAborted as e:
            self.status = "failed"
            self.log_line(str(e), update_fields=["status", "modified"])
        except SoftTimeLimitExceeded:
            raise
        except Exception as e:
            if isinstance(e, RecoverableFailure) and recoverable:
                raise e
            self.status = "failed"
            self.log_line(str(e) or repr(e), update_fields=["status", "modified"])

    @classmethod
    def retry_pending(cls, operation_id, expected_retry_count=None):
        try:
            operation = cls.objects.get(pk=operation_id)
        except cls.DoesNotExist:
            return
        if expected_retry_count is not None and operation.retry_count != expected_retry_count:
            return
        if operation.status != "failed":
            return
        operation.status = "idle"
        operation.save(update_fields=["status", "modified"])
        upgrade_firmware.apply_async((operation.pk,))

    @classmethod
    def dispatch_due_pending_retries(cls):
        now = timezone.now()
        due_operations = cls.objects.filter(
            status="failed",
            next_retry_at__lte=now,
        )
        for operation in due_operations:
            operation.retry_pending(operation.pk)


class AbstractBatchUpgradeOperation(UpgradeOptionsMixin, StatusTrackingMixin, TimeStampedEditableModel):
    STATUS_CHOICES = (
        ("idle", _("idle")),
        ("scheduled", _("scheduled")),
        ("in-progress", _("in progress")),
        ("cancelled", _("cancelled")),
        ("failed", _("failed")),
        ("success", _("success")),
    )
    build = models.ForeignKey(
        get_model_name("Build"),
        on_delete=models.CASCADE,
        verbose_name=_("firmware build"),
    )
    status = models.CharField(
        _("status"),
        max_length=16,
        choices=STATUS_CHOICES,
        default="idle",
        db_index=True,
    )
    is_persistent = models.BooleanField(
        _("preserve settings"),
        default=True,
        help_text=_("Keep device configuration across the upgrade."),
    )
    group = models.ForeignKey(
        swapper.get_model_name("config", "DeviceGroup"),
        on_delete=models.CASCADE,
        blank=True,
        null=True,
        verbose_name=_("device group"),
    )
    location = models.ForeignKey(
        swapper.get_model_name("config", "Location"),
        on_delete=models.CASCADE,
        blank=True,
        null=True,
        verbose_name=_("location"),
    )
    firmwareless = models.BooleanField(
        _("include devices without firmware"),
        default=False,
    )
    scheduled_at = models.DateTimeField(
        _("scheduled at"),
        blank=True,
        null=True,
        help_text=_("Date and time when the operation is scheduled to run."),
    )
    initiated_by = models.ForeignKey(
        settings.AUTH_USER_MODEL,
        on_delete=models.SET_NULL,
        blank=True,
        null=True,
        verbose_name=_("initiated by"),
    )

    class Meta:
        abstract = True
        verbose_name = _("Batch Upgrade Operation")
        verbose_name_plural = _("Batch Upgrade Operations")
        ordering = ("-created",)

    def __str__(self):
        return f"{self.build} - {self.get_status_display()}"

    @cached_property
    def upgrader_class(self):
        firmware_image = self.build.firmwareimage_set.first()
        if not firmware_image:
            return None
        category = self.build.category
        return get_upgrader_class_for_device(None, category=category)

    @classmethod
    def dry_run(cls, build, group=None, location=None):
        DeviceFirmware = load_model("DeviceFirmware")
        Device = swapper.load_model("config", "Device")
        device_firmwares = build._find_related_device_firmwares(
            select_devices=True, group=group, location=location
        )
        devices = Device.objects.filter(firmware__isnull=True, is_active=True)
        if group:
            devices = devices.filter(group=group)
        if location:
            devices = devices.filter(location=location)
        return {
            "device_firmwares": device_firmwares,
            "devices": devices,
        }

    def upgrade(self, firmwareless=False):
        self.status = "in-progress"
        self.save(update_fields=["status", "modified"])
        try:
            self.create_operations(firmwareless=firmwareless)
        except Exception as e:
            self.status = "failed"
            self.save(update_fields=["status", "modified"])
            logger.exception(f"Failed to execute batch upgrade operation: {e}")
            return
        if not self.operations.filter(status__in=["idle", "in-progress"]).exists():
            self.status = "success"
            self.save(update_fields=["status", "modified"])

    def create_operations(self, firmwareless=False):
        pass

    @classmethod
    def execute_due_scheduled(cls):
        now = timezone.now()
        batches = cls.objects.filter(
            status="scheduled",
            scheduled_at__lte=now,
        )
        for batch in batches:
            batch.status = "idle"
            batch.save(update_fields=["status", "modified"])
            batch_upgrade_operation.delay(batch.pk, batch.firmwareless)

    @classmethod
    def send_pending_reminders(cls):
        pass
