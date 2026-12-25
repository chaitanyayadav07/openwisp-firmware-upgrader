from datetime import timedelta
from unittest import mock

from celery.exceptions import SoftTimeLimitExceeded
from django.test import TransactionTestCase
from django.utils import timezone

from openwisp_utils.tests import capture_any_output

from .. import settings as app_settings
from .. import tasks
from ..exceptions import RecoverableFailure
from ..swapper import load_model
from ..utils import UpgradeProgress
from .base import TestUpgraderMixin, time_travel

BatchUpgradeOperation = load_model("BatchUpgradeOperation")
UpgradeOperation = load_model("UpgradeOperation")


class TestTasks(TestUpgraderMixin, TransactionTestCase):
    _mock_upgrade = "openwisp_firmware_upgrader.upgraders.openwrt.OpenWrt.upgrade"
    _mock_connect = "openwisp_controller.connection.models.DeviceConnection.connect"

    @mock.patch("openwisp_firmware_upgrader.tasks.logger.warning")
    @mock.patch.object(UpgradeOperation, "upgrade", side_effect=SoftTimeLimitExceeded())
    def test_upgrade_firmware_timeout(self, mocked_upgrade, mocked_warning):
        with mock.patch.object(tasks.upgrade_firmware, "apply_async"):
            device = self._get_openwrt_device()
            image = self._create_firmware_image()
            operation = UpgradeOperation.objects.create(
                device_firmware=device.firmware,
                image=image,
                status="in-progress",
            )
            tasks.upgrade_firmware.run(operation.pk)
            operation.refresh_from_db()
            self.assertEqual(operation.status, "failed")
            self.assertIn(
                "Operation timed out while waiting to verify the upgrade.",
                operation.log,
            )
            self.assertIn(
                "The firmware outcome on the device is unconfirmed.",
                operation.log,
            )
            self.assertNotIn("SoftTimeLimitExceeded", operation.log)
            mocked_warning.assert_called_once_with(
                "SoftTimeLimitExceeded raised in upgrade_firmware task"
            )

    @mock.patch("openwisp_firmware_upgrader.tasks.logger.warning")
    def test_upgrade_firmware_timeout_during_upgrade(self, mocked_warning):
        def fake_upgrade(*args, **kwargs):
            raise SoftTimeLimitExceeded()

        device = self._get_openwrt_device()
        image = self._create_firmware_image()
        operation = UpgradeOperation.objects.create(
            device_firmware=device.firmware,
            image=image,
            status="in-progress",
        )
        with mock.patch.object(self.upgrader_class, "upgrade", side_effect=fake_upgrade):
            tasks.upgrade_firmware.run(operation.pk)
            operation.refresh_from_db()
            self.assertEqual(operation.status, "failed")
            self.assertIn(
                "Operation timed out while waiting to verify the upgrade.",
                operation.log,
            )
            self.assertNotIn("SoftTimeLimitExceeded", operation.log)
            mocked_warning.assert_called_once_with(
                "SoftTimeLimitExceeded raised in upgrade_firmware task"
            )

    @mock.patch("openwisp_firmware_upgrader.tasks.logger.warning")
    def test_upgrade_firmware_resilience(self, mocked_logger, *args):
        upgrade_op_id = "non_existent_id"
        try:
            tasks.upgrade_firmware.run(upgrade_op_id)
        except Exception as e:
            self.fail(f"upgrade_firmware() raised an exception: {e}")
        mocked_logger.assert_called_once_with(
            f"The UpgradeOperation object with id {upgrade_op_id} has been deleted"
        )

    @mock.patch("openwisp_firmware_upgrader.tasks.logger.warning")
    @mock.patch("openwisp_firmware_upgrader.base.models.AbstractUpgradeOperation.upgrade")
    def test_upgrade_firmware_deleted_during_run(self, mocked_upgrade, mocked_logger):
        device = self._get_openwrt_device()
        image = self._create_firmware_image()
        op = UpgradeOperation.objects.create(
            device_firmware=device.firmware,
            image=image,
            status="idle",
        )

        def delete_op(*args, **kwargs):
            op.delete()
            raise UpgradeOperation.DoesNotExist

        mocked_upgrade.side_effect = delete_op
        try:
            tasks.upgrade_firmware.run(op.pk)
        except Exception as e:
            self.fail(f"upgrade_firmware() raised an exception: {e}")
        mocked_logger.assert_called_once_with(
            f"The UpgradeOperation object with id {op.pk} or a related object has been deleted"
        )

    @mock.patch("openwisp_firmware_upgrader.tasks.logger.warning")
    @mock.patch("openwisp_firmware_upgrader.tasks.load_model")
    def test_batch_upgrade_operation_resilience(self, mocked_load_model, mocked_logger):
        batch_id = "non_existent_id"
        mocked_batch_model = mock.MagicMock()
        mocked_batch_model.objects.get.side_effect = ObjectDoesNotExist
        mocked_load_model.return_value = mocked_batch_model
        try:
            tasks.batch_upgrade_operation.run(batch_id, firmwareless=False)
        except Exception as e:
            self.fail(f"batch_upgrade_operation() raised an exception: {e}")
        mocked_logger.assert_called_once_with(
            f"The BatchUpgradeOperation object with id {batch_id} has been deleted"
        )

    @mock.patch("openwisp_firmware_upgrader.tasks.logger.warning")
    def test_batch_upgrade_operation_timeout(self, mocked_warning):
        batch = self._create_batch_upgrade_operation()
        with mock.patch.object(batch, "upgrade", side_effect=SoftTimeLimitExceeded()):
            with mock.patch("openwisp_firmware_upgrader.tasks.load_model") as mocked_load:
                mocked_load.return_value.objects.get.return_value = batch
                tasks.batch_upgrade_operation.run(batch.pk, firmwareless=False)
                self.assertEqual(batch.status, "failed")
                mocked_warning.assert_called_once_with(
                    "SoftTimeLimitExceeded raised in batch_upgrade_operation task"
                )
