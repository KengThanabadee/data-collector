import asyncio
from contextlib import redirect_stderr
from dataclasses import replace
import io
import unittest
from unittest.mock import patch

from data_collector.contracts import RawRecord, canonical, digest, strict_json
from data_collector.journal import Journal
from data_collector.lane import DurabilityUnknown, IngressWriter, LaneStopped, PENDING_CLOCK_EPOCH
from data_collector.queues import ByteQueue, QueueCapacity, QueueLimits
from data_collector.segments import iter_segment_records
from data_collector.writer import recover_session
from data_collector.clocklog import SOURCE
from tests.helpers import LaneHarness


def assessment_write(record):
    return record.channel == 'clock_assessments'


class LaneTests(LaneHarness, unittest.IsolatedAsyncioTestCase):
    def small_queue(self, items=2, item_bytes=8192):
        return ByteQueue(QueueLimits(max_bytes=32768,max_items=items,max_item_bytes=item_bytes),
                         now_ns=lambda:self.mono[0])

    def native(self, lane):
        return [r for r in self.records(lane) if r.kind=='ws_message']

    def emergency_events(self, path):
        with Journal(path,venue='deribit',environment='production') as journal:
            return [strict_json(RawRecord.from_bytes(v).body) for v in journal.encoded_records(allow_unsealed=True)]

    async def test_ingress_rejects_clock_regression_and_identity_reuse(self):
        lane,_=self.lane();ingress=IngressWriter(lane.writer,'capture','process')
        first=self.received(lane);ingress.append_batch((first,))
        late=self.received(lane,1)
        with self.assertRaises(ValueError):
            ingress.append_batch((replace(late,receipt=replace(late.receipt,monotonic_ns=first.receipt.monotonic_ns-1)),))
        with self.assertRaises(ValueError):ingress.append_batch((first,))
        with self.assertRaises(ValueError):IngressWriter(lane.writer,'capture','process')

    async def test_raw_acknowledgement_matches_archived_bytes_and_ingress_order(self):
        lane,_=self.lane();await self.measured(lane)
        originals=[self.received(lane,n) for n in range(3)]
        acks=await asyncio.wait_for(asyncio.gather(*map(lane.submit_received,originals)),5)
        lane.stop('budget_complete');report=await asyncio.wait_for(lane.test_task,5)
        native=self.native(lane)
        self.assertEqual([r.body for r in native],[r.body for r in originals])
        self.assertEqual([a.ingress_ordinal for a in acks],[0,1,2])
        self.assertEqual([a.raw_sha256 for a in acks],[digest(r.to_bytes()) for r in native])
        self.assertTrue(all(a.timing_valid for a in acks))
        self.assertEqual(report['durable_records'],3)
        self.assertIsNone(report['writer_error'])
        self.assertEqual(report['failure_controls_durable'],0)
        self.assertEqual(self.controls(lane)[-1]['payload']['reason'],'budget_complete')
        self.assertEqual(lane.queue.health()['bytes'],0)

    async def test_raw_capture_survives_forward_and_backward_utc_steps(self):
        for step in (-500_000_000,500_000_000):
            with self.subTest(step=step):
                lane,_=self.lane();await self.measured(lane)
                self.mono[0]+=60
                healthy=await asyncio.wait_for(lane.submit_clock(*self.clock_request(lane,1)),5)
                self.assertTrue(healthy.assessment.aligned)
                original=self.received(lane)
                with self.held(lane) as (entered,release):
                    future=lane.submit_received(original)
                    self.assertTrue(await asyncio.to_thread(entered.wait,2))
                    self.utc+=step;self.mono[0]+=1
                    release.set();before=await asyncio.wait_for(future,5)
                self.assertTrue(before.timing_valid)
                self.assertEqual(before.receive_to_durable_ns,1)
                changed=await asyncio.wait_for(lane.submit_clock(*self.clock_request(lane,2)),5)
                self.assertTrue(changed.timing_valid)
                self.assertFalse(changed.assessment.aligned)
                self.assertEqual(changed.assessment.reason,'wall_step')
                self.assertNotEqual(changed.assessment.anchor.clock_epoch,before.clock_epoch)
                after_record=self.received(lane,1)
                after=await asyncio.wait_for(lane.submit_received(after_record),5)
                self.assertTrue(after.timing_valid)
                self.assertEqual(after.clock_epoch,changed.assessment.anchor.clock_epoch)
                self.assertTrue(lane.health()['accepting'])
                for sequence in (3,4):
                    self.mono[0]+=60
                    recovered=await asyncio.wait_for(lane.submit_clock(*self.clock_request(lane,sequence)),5)
                self.assertTrue(recovered.assessment.aligned)
                self.assertEqual(recovered.assessment.anchor.clock_epoch,after.clock_epoch)
                lane.stop();await asyncio.wait_for(lane.test_task,5)
                self.assertEqual([r.receipt for r in self.native(lane)],
                    [replace(original.receipt,clock_epoch=before.clock_epoch),
                     replace(after_record.receipt,clock_epoch=after.clock_epoch)])
                self.assertEqual([r.body for r in self.native(lane)],[original.body,after_record.body])
                self.assertEqual(self.clock_replay(lane),recovered.assessment)
                self.assertEqual(lane.health()['failure_controls_durable'],0)
                self.assertTrue(all(event['timing_basis']=='process_monotonic' for event in self.controls(lane)))

    async def test_received_epochs_follow_queued_clock_boundaries_without_waiting_for_disk(self):
        lane,_=self.lane()
        first_sample=lane.submit_clock(*self.clock_request(lane))
        originals=[self.received(lane)]
        first=lane.submit_received(originals[-1])
        self.mono[0]+=60
        second_sample=lane.submit_clock(*self.clock_request(lane,1))
        originals.append(self.received(lane,1))
        second=lane.submit_received(originals[-1])
        self.mono[0]+=61
        stale_sample=lane.submit_clock(*self.clock_request(lane,2))
        originals.append(self.received(lane,2))
        third=lane.submit_received(originals[-1])
        self.assertIsNone(lane._clock.assessment)
        self.start(lane)
        a,raw_a,b,raw_b,c,raw_c=await asyncio.wait_for(
            asyncio.gather(first_sample,first,second_sample,second,stale_sample,third),5)
        self.assertTrue(b.assessment.aligned)
        self.assertEqual(c.assessment.reason,'sample_stale')
        self.assertEqual([ack.clock_epoch for ack in (raw_a,raw_b,raw_c)],
            [a.assessment.anchor.clock_epoch,b.assessment.anchor.clock_epoch,c.assessment.anchor.clock_epoch])
        self.assertNotEqual(raw_a.clock_epoch,raw_c.clock_epoch)
        self.assertEqual(c.assessment.anchor.epoch_started_ordinal,2)
        lane.stop();await asyncio.wait_for(lane.test_task,5)
        self.assertEqual([r.receipt.connection_id for r in self.records(lane)[:9]],
                         [SOURCE,'control:clock-assessment','connection']*3)
        for original,stored,ack in zip(originals,self.native(lane),(raw_a,raw_b,raw_c),strict=True):
            self.assertEqual(stored.receipt,replace(original.receipt,clock_epoch=ack.clock_epoch))
            self.assertEqual(stored.body,original.body)
            self.assertEqual(stored.record_id,original.record_id)
            self.assertEqual(digest(stored.to_bytes()),ack.raw_sha256)
            self.assertTrue(ack.timing_valid)
        self.assertEqual([ack.ingress_ordinal for ack in (raw_a,raw_b,raw_c)],[0,1,2])
        self.assertEqual(self.clock_replay(lane),c.assessment)
        self.assertEqual(lane.health()['clock']['pin']['count'],3)
        self.assertTrue(all(r.receipt.clock_epoch!=PENDING_CLOCK_EPOCH for r in self.records(lane)))

    async def test_unmeasured_prelabelled_or_altered_input_is_not_admitted(self):
        lane,_=self.lane()
        with self.assertRaises(ValueError):lane.submit_received(self.received(lane))
        sample,source=self.clock_request(lane)
        with self.assertRaises(ValueError):lane.submit_clock(sample,replace(source,body=b'changed'))
        self.assertEqual(lane.queue.health()['bytes'],0)
        self.assertEqual(lane.health()['clock']['submitted'],0)
        admitted=lane.submit_clock(sample,source)
        before=lane.queue.health()['bytes']
        record=self.received(lane)
        with self.assertRaises(ValueError):
            lane.submit_received(replace(record,receipt=replace(record.receipt,clock_epoch='epoch')))
        with self.assertRaises(ValueError):lane.submit_received(None)
        self.assertEqual(lane.queue.health()['bytes'],before)
        self.start(lane);await asyncio.wait_for(admitted,5)

    async def test_admission_preflights_larger_final_clock_label(self):
        lane,_=self.lane()
        sample=lane.submit_clock(*self.clock_request(lane))
        record=self.received(lane)
        maximum_pending=replace(record,native_fields_json=canonical(dict(collector_ingress_ordinal=2**63-1)))
        original_limit=lane.writer.limits
        with patch.object(lane.writer,'limits',replace(original_limit,max_record_bytes=len(maximum_pending.to_bytes()))):
            with self.assertRaises(QueueCapacity):lane.submit_received(record)
        self.assertEqual(lane.health()['unconfirmed_records'],1)
        self.start(lane);await asyncio.wait_for(sample,5)

    async def test_cancelled_caller_does_not_drop_accepted_raw_message(self):
        lane,_=self.lane()
        sample=lane.submit_clock(*self.clock_request(lane))
        original=self.received(lane)
        future=lane.submit_received(original);future.cancel()
        lane.stop();self.start(lane);await asyncio.wait_for(lane.test_task,5)
        assessment=(await sample).assessment
        native,=self.native(lane)
        self.assertEqual(native.receipt,replace(original.receipt,clock_epoch=assessment.anchor.clock_epoch))
        self.assertEqual(native.body,original.body)
        self.assertEqual(lane.health()['unconfirmed_records'],0)
        self.assertEqual(lane.queue.health()['bytes'],0)

    async def test_capacity_halts_only_rejected_connection_and_persists_open_loss_control(self):
        lane,_=self.lane(queue=self.small_queue())
        sample=lane.submit_clock(*self.clock_request(lane))
        first=lane.submit_received(self.received(lane))
        with self.assertRaises(QueueCapacity):lane.submit_received(self.received(lane,1))
        with self.assertRaises(LaneStopped):lane.submit_received(self.received(lane,1))
        self.start(lane);await asyncio.wait_for(asyncio.gather(sample,first),5)
        other=lane.submit_received(self.received(lane,connection='fresh-connection'))
        await asyncio.wait_for(other,5)
        lane.stop();report=await asyncio.wait_for(lane.test_task,5)
        self.assertEqual(report['durable_records'],2)
        self.assertEqual(report['failed_connections'],1)
        self.assertIsNone(report['venue_failure'])
        failure=next(v for v in self.controls(lane) if v['kind']=='ingress_halted')['payload']
        self.assertEqual(failure['scope'],'connection')
        self.assertTrue(failure['interval_open'])
        self.assertEqual(failure['rejected']['receipt']['receive_seq'],1)
        self.assertEqual(failure['reason'],'queue_capacity')

    async def test_full_connection_failure_map_is_bounded_even_without_accepted_messages(self):
        lane,_=self.lane(queue=self.small_queue(4,4096));await self.measured(lane)
        for connection in ('0','1','2','3','beyond'):
            with self.assertRaises(QueueCapacity):
                lane.submit_received(self.received(lane,connection=connection,body=b'x'*5000))
        report=await asyncio.wait_for(lane.test_task,5)
        self.assertEqual(report['failed_connections'],4)
        self.assertEqual(report['durable_records'],0)
        self.assertEqual(report['venue_failure'],'session_connection_bound')
        self.assertEqual(report['failure_controls_durable'],5)

    async def test_clock_overflow_halts_lane_and_drains_previously_accepted_raw(self):
        lane,_=self.lane(queue=self.small_queue())
        sample=lane.submit_clock(*self.clock_request(lane))
        future=lane.submit_received(self.received(lane))
        self.mono[0]+=60
        with self.assertRaises(QueueCapacity):lane.submit_clock(*self.clock_request(lane,1))
        self.start(lane);await asyncio.wait_for(asyncio.gather(sample,future,lane.test_task),5)
        self.assertEqual(lane.health()['venue_failure'],'clock_queue_admission_failed')
        self.assertEqual(lane.health()['clock']['submitted'],1)
        self.assertEqual(lane.health()['durable_records'],1)
        self.assertEqual(lane.queue.health()['bytes'],0)

    async def test_process_clock_fault_during_write_keeps_raw_and_halts(self):
        for change in ('monotonic','epoch'):
            with self.subTest(change=change):
                stamp=[self.observe()]
                lane,_=self.lane(observe=lambda:stamp[0]);await self.measured(lane)
                with self.held(lane) as (entered,release):
                    future=lane.submit_received(self.received(lane))
                    self.assertTrue(await asyncio.to_thread(entered.wait,2))
                    utc,mono,epoch=stamp[0]
                    stamp[0]=(utc,mono-1,epoch) if change=='monotonic' else (utc,mono,'different-process-epoch')
                    release.set();ack=await asyncio.wait_for(future,5)
                    await asyncio.wait_for(lane.test_task,5)
                self.assertFalse(ack.timing_valid)
                self.assertIsNone(ack.receive_to_durable_ns)
                self.assertFalse(lane.health()['accepting'])
                self.assertTrue(any(event['kind']=='ingress_halted' for event in self.controls(lane)))
                self.assertTrue(all(not event['control_time_valid'] for event in self.controls(lane)))
                self.assertEqual(len(self.native(lane)),1)

    async def test_observation_monotonic_regression_latches_even_with_nonnegative_latency(self):
        stamp=[self.observe()]
        lane,_=self.lane(observe=lambda:stamp[0]);await self.measured(lane)
        stamp[0]=(self.utc+1000,2000,'epoch')
        self.assertTrue(lane._observation()[1])
        stamp[0]=(self.utc+500,1500,'epoch')
        ack=await asyncio.wait_for(lane.submit_received(self.received(lane)),5)
        await asyncio.wait_for(lane.test_task,5)
        self.assertFalse(ack.timing_valid)
        self.assertIsNone(ack.receive_to_durable_ns)
        stamp[0]=(self.utc+2000,3000,'epoch')
        self.assertFalse(lane._observation()[1])

    async def test_unreadable_clock_preserves_raw_with_explicit_unknown_control_time(self):
        broken=[False]
        def observe():
            if broken[0]:raise ValueError('injected clock error')
            return self.observe()
        lane,_=self.lane(observe=observe);await self.measured(lane)
        future=lane.submit_received(self.received(lane));broken[0]=True
        ack=await asyncio.wait_for(future,5);await asyncio.wait_for(lane.test_task,5)
        self.assertFalse(ack.timing_valid)
        self.assertIsNone(ack.receive_to_durable_ns)
        self.assertEqual(len(self.native(lane)),1)
        for event in self.controls(lane):
            self.assertFalse(event['control_time_valid'])
            self.assertEqual(event['control_time_source'],'last_healthy_observation')

    async def test_queue_clock_fault_during_raw_write_invalidates_inflight_ack(self):
        lane,_=self.lane();await self.measured(lane)
        with self.held(lane) as (entered,release):
            future=lane.submit_received(self.received(lane))
            self.assertTrue(await asyncio.to_thread(entered.wait,2))
            with patch.object(lane.queue,'now_ns',side_effect=ValueError('injected queue clock failure')):
                with self.assertRaises(ValueError):lane.submit_received(self.received(lane,1))
            release.set()
            ack=await asyncio.wait_for(future,5);await asyncio.wait_for(lane.test_task,5)
        self.assertFalse(ack.timing_valid)
        self.assertIsNone(ack.receive_to_durable_ns)
        self.assertEqual(lane.health()['venue_failure'],'queue_clock_or_closed')
        self.assertEqual(lane.health()['durable_records'],1)
        self.assertEqual(lane.queue.health()['bytes'],0)

    async def test_queue_clock_fault_during_clock_write_invalidates_completion_timing(self):
        lane,_=self.lane()
        future=lane.submit_clock(*self.clock_request(lane))
        with self.held(lane,'append',assessment_write) as (entered,release):
            self.start(lane);self.assertTrue(await asyncio.to_thread(entered.wait,2))
            with patch.object(lane.queue,'now_ns',side_effect=ValueError('clock error')):
                with self.assertRaises(ValueError):lane.submit_received(self.received(lane))
            release.set()
            ack=await asyncio.wait_for(future,5);await asyncio.wait_for(lane.test_task,5)
        self.assertFalse(ack.timing_valid)
        self.assertIsNone(ack.receive_to_durable_ns)
        self.clock_replay(lane);self.assertEqual(lane._clock.pin.count,1)

    async def test_receive_to_durable_deadline_failure_keeps_raw_and_reports_measured_latency(self):
        lane,_=self.lane();await self.measured(lane)
        with self.held(lane) as (entered,release):
            future=lane.submit_received(self.received(lane))
            self.assertTrue(await asyncio.to_thread(entered.wait,2))
            self.mono[0]+=5_000_000_000;release.set()
            ack=await asyncio.wait_for(future,5);await asyncio.wait_for(lane.test_task,5)
        self.assertFalse(ack.timing_valid)
        self.assertEqual(ack.receive_to_durable_ns,5_000_000_000)
        self.assertFalse(lane.health()['accepting'])
        self.assertEqual(lane.health()['venue_failure'],'receive_durable_deadline_or_clock_invalid')
        self.assertEqual(len(self.native(lane)),1)

    async def test_cancellation_waits_for_inflight_disk_operation_before_closing_owner(self):
        lane,_=self.lane();await self.measured(lane);task=lane.test_task
        with self.held(lane) as (entered,release):
            future=lane.submit_received(self.received(lane))
            self.assertTrue(await asyncio.to_thread(entered.wait,2))
            for _ in range(2):
                task.cancel();await asyncio.sleep(0)
                self.assertFalse(task.done());self.assertFalse(lane.writer.closed)
                self.assertFalse(future.done());self.assertGreater(lane.queue.health()['bytes'],0)
            release.set()
            with self.assertRaises(asyncio.CancelledError):await asyncio.wait_for(task,5)
        self.assertTrue((await future).timing_valid)
        self.assertTrue(lane.writer.closed)
        self.assertEqual(len(self.native(lane)),1)
        self.assertEqual(lane.health()['venue_failure'],'worker_cancelled')

    async def test_cancellation_during_clock_pair_never_interleaves_failure_controls(self):
        lane,_=self.lane()
        future=lane.submit_clock(*self.clock_request(lane))
        with self.held(lane,'append',assessment_write) as (entered,release):
            task=self.start(lane);self.assertTrue(await asyncio.to_thread(entered.wait,2))
            future.cancel();task.cancel();await asyncio.sleep(0)
            self.assertFalse(task.done());self.assertGreater(lane.queue.health()['bytes'],0)
            release.set()
            with self.assertRaises(asyncio.CancelledError):await asyncio.wait_for(task,5)
        self.assertEqual([r.receipt.connection_id for r in self.records(lane)[:2]],
                         [SOURCE,'control:clock-assessment'])
        self.clock_replay(lane);self.assertEqual(lane._clock.pin.count,1)
        self.assertEqual(lane.queue.health()['bytes'],0)

    async def test_failed_clock_write_never_acknowledges_dependent_raw(self):
        lane,emergency=self.lane()
        sample=lane.submit_clock(*self.clock_request(lane))
        future=lane.submit_received(self.received(lane))
        original=lane.writer.append
        def fail(record):
            if assessment_write(record):raise OSError('injected clock assessment write failure')
            return original(record)
        with patch.object(lane.writer,'append',side_effect=fail),redirect_stderr(io.StringIO()):
            self.start(lane);await asyncio.wait_for(lane.test_task,5)
        for pending in (sample,future):
            with self.assertRaises(DurabilityUnknown):await pending
        self.assertIsNone(lane._clock.assessment)
        self.assertEqual(lane.health()['durable_records'],0)
        self.assertEqual(lane.health()['unconfirmed_records'],2)
        self.assertGreater(lane.queue.health()['bytes'],0)
        event,=self.emergency_events(emergency)
        self.assertEqual(event['payload']['clock']['submitted'],1)
        self.assertEqual(event['payload']['clock']['pin']['count'],0)
        self.assertEqual(event['payload']['unconfirmed_records'],2)

    async def test_writer_failure_reports_uncertainty_and_uses_independent_control_wal(self):
        lane,emergency=self.lane();await self.measured(lane)
        stderr=io.StringIO()
        with patch.object(lane.writer,'append_batch',side_effect=OSError('injected disk failure')),redirect_stderr(stderr):
            future=lane.submit_received(self.received(lane))
            report=await asyncio.wait_for(lane.test_task,5)
        with self.assertRaises(DurabilityUnknown):await future
        self.assertEqual(report['unconfirmed_records'],1)
        self.assertGreater(lane.queue.health()['bytes'],0)
        self.assertIsNotNone(report['emergency_control_id'])
        event,=self.emergency_events(emergency)
        self.assertEqual(event['kind'],'writer_unconfirmed')
        self.assertEqual(event['payload']['watermarks'][0]['last_submitted_seq'],0)
        self.assertIsNone(event['payload']['watermarks'][0]['last_durable'])
        self.assertIn('"emergency_durable":true',stderr.getvalue())

    async def test_both_disks_failed_emit_health_without_claiming_durable_failure_control(self):
        lane,_=self.lane();await self.measured(lane);stderr=io.StringIO()
        with patch.object(lane.writer,'append_batch',side_effect=OSError()),patch.object(
                lane.emergency_writer,'append',side_effect=OSError()),redirect_stderr(stderr):
            future=lane.submit_received(self.received(lane))
            report=await asyncio.wait_for(lane.test_task,5)
        with self.assertRaises(DurabilityUnknown):await future
        self.assertIsNone(report['emergency_control_id'])
        self.assertEqual(report['failure_controls_durable'],0)
        self.assertIn('"emergency_durable":false',stderr.getvalue())

    async def test_complete_but_unacknowledged_frame_can_be_recovered_without_false_success(self):
        lane,_=self.lane();await self.measured(lane)
        original=lane.writer.append_batch
        def fail_after_fsync(records):
            original(records)
            raise OSError('failed after actual durable append')
        record=self.received(lane)
        with patch.object(lane.writer,'append_batch',side_effect=fail_after_fsync),redirect_stderr(io.StringIO()):
            future=lane.submit_received(record)
            report=await asyncio.wait_for(lane.test_task,5)
        with self.assertRaises(DurabilityUnknown):await future
        self.assertEqual(report['durable_records'],0)
        base=lane.writer.directory.parent.parent
        recovered=recover_session(lane.writer.directory,base/'archive')
        records=[r for path in recovered for r in iter_segment_records(path) if r.kind=='ws_message']
        self.assertEqual([r.record_id for r in records],[record.record_id])

    async def test_pending_connection_loss_control_survives_primary_control_write_failure(self):
        lane,emergency=self.lane(queue=self.small_queue())
        futures=[lane.submit_clock(*self.clock_request(lane)),lane.submit_received(self.received(lane))]
        with self.assertRaises(QueueCapacity):lane.submit_received(self.received(lane,1))
        with patch.object(lane.writer,'append',side_effect=OSError()),redirect_stderr(io.StringIO()):
            self.start(lane);await asyncio.wait_for(lane.test_task,5)
        for future in futures:
            with self.assertRaises(DurabilityUnknown):await future
        event,=self.emergency_events(emergency)
        lost=event['payload']['unpersisted_controls'][0]
        self.assertEqual(lost['reason'],'queue_capacity')
        self.assertEqual(lost['rejected']['receipt']['receive_seq'],1)


if __name__=='__main__':unittest.main()
