from dataclasses import replace
import unittest

from data_collector.clock import ClockMonitor, ClockRestartRequired, ClockSample


class ClockTests(unittest.TestCase):
    def setUp(self):
        self.monitor = ClockMonitor('process', sample_interval_ns=60, max_sample_age_ns=60,
                                    max_offset_ns=100, step_tolerance_ns=2)

    def sample(self, mono, **kwargs):
        return ClockSample(1000+mono, mono, kwargs.get('offset',0), kwargs.get('uncertainty',0),
                           kwargs.get('boot','boot'), 'a'*64)

    def test_two_spaced_samples_preserve_exact_utc_and_offset_bound(self):
        first=self.monitor.sample(self.sample(10,offset=50,uncertainty=20),ingress_ordinal=0)
        self.assertFalse(first.aligned)
        second=self.monitor.sample(self.sample(70,offset=50,uncertainty=20),ingress_ordinal=4)
        self.assertTrue(second.aligned)
        self.assertEqual(second.anchor.utc_ns,1070)
        self.assertEqual(second.anchor.uncertainty_ns,70)
        self.assertEqual(second.anchor.boundary,(10,0))
        self.assertEqual(second.evidence_sha256,'a'*64)

    def test_fast_repeated_samples_do_not_count_as_two_health_checks(self):
        for mono in (10,11,20,69):
            self.assertFalse(self.monitor.sample(self.sample(mono),ingress_ordinal=0).aligned)
        self.assertTrue(self.monitor.sample(self.sample(70),ingress_ordinal=0).aligned)

    def test_wall_step_opens_new_epoch_and_needs_two_later_healthy_samples(self):
        self.monitor.sample(self.sample(10),ingress_ordinal=0)
        old=self.monitor.sample(self.sample(70),ingress_ordinal=1).anchor
        stepped=replace(self.sample(80),utc_ns=500)
        fault=self.monitor.sample(stepped,ingress_ordinal=2)
        self.assertEqual(fault.reason,'wall_step')
        self.assertEqual(fault.invalidated_epoch,old.clock_epoch)
        self.assertEqual(fault.anchor.boundary,(80,2))
        self.assertEqual(self.monitor.prior_anchors[0].healthy_samples,0)
        for mono in (90,150):
            result=self.monitor.sample(replace(self.sample(mono),utc_ns=500+mono-80),ingress_ordinal=3)
        self.assertTrue(result.aligned)
        self.assertNotEqual(result.anchor.clock_epoch,old.clock_epoch)

    def test_bad_reference_including_uncertainty_resets_recovery(self):
        self.monitor.sample(self.sample(10),ingress_ordinal=0)
        self.monitor.sample(self.sample(70),ingress_ordinal=0)
        fault=self.monitor.sample(self.sample(80,offset=-90,uncertainty=11),ingress_ordinal=1)
        self.assertFalse(fault.aligned)
        self.assertEqual(fault.reason,'reference_offset_or_uncertainty')
        self.assertIsNotNone(fault.invalidated_epoch)
        self.assertFalse(self.monitor.sample(self.sample(90),ingress_ordinal=1).aligned)
        self.assertTrue(self.monitor.sample(self.sample(150),ingress_ordinal=1).aligned)

    def test_stale_gap_starts_new_recovery_epoch(self):
        self.monitor.sample(self.sample(10),ingress_ordinal=0)
        self.assertTrue(self.monitor.sample(self.sample(70),ingress_ordinal=0).aligned)
        fault=self.monitor.sample(self.sample(140),ingress_ordinal=1)
        self.assertEqual(fault.reason,'sample_stale')
        self.assertFalse(fault.aligned)
        self.assertIsNotNone(fault.invalidated_epoch)

    def test_boot_regression_and_ingress_regression_require_fresh_session(self):
        for kind in ('boot','mono','ordinal'):
            with self.subTest(kind=kind):
                monitor=ClockMonitor('process')
                monitor.sample(self.sample(10),ingress_ordinal=2)
                sample=self.sample(9 if kind=='mono' else 20,boot='new' if kind=='boot' else 'boot')
                with self.assertRaises(ClockRestartRequired):
                    monitor.sample(sample,ingress_ordinal=1 if kind=='ordinal' else 2)
                with self.assertRaises(ClockRestartRequired):
                    monitor.sample(self.sample(100),ingress_ordinal=3)

    def test_invalid_measurement_and_duplicate_sample_do_not_advance_state(self):
        with self.assertRaises(ValueError):ClockSample(1,1,True,0,'boot','a'*64)
        with self.assertRaises(ValueError):ClockSample(1,1,0,0,'boot','bad')
        with self.assertRaises(ValueError):ClockSample(1,1,0,0,'b'*129,'a'*64)
        self.monitor.sample(self.sample(10),ingress_ordinal=0)
        with self.assertRaises(ValueError):self.monitor.sample(self.sample(10),ingress_ordinal=0)
        self.assertTrue(self.monitor.sample(self.sample(70),ingress_ordinal=0).aligned)

    def test_epoch_history_cap_fails_closed(self):
        monitor=ClockMonitor('process',max_epochs=1)
        monitor.sample(self.sample(10),ingress_ordinal=0)
        with self.assertRaises(ClockRestartRequired):
            monitor.sample(replace(self.sample(20),utc_ns=9_000_000),ingress_ordinal=1)
        self.assertEqual(monitor.prior_anchors,())

    def test_sample_only_consecutive_stale_epochs_preserve_original_policy(self):
        epochs=[self.monitor.sample(self.sample(mono),ingress_ordinal=0).anchor.clock_epoch
                for mono in (10,70,140,210)]
        self.assertEqual(epochs,['process:clock:0','process:clock:0','process:clock:1','process:clock:2'])


if __name__=='__main__':unittest.main()
