// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// These tests drive the recording points with their own clock readings.
use super::*;
use novarocks_execution_types::TaskDiagnostics;

const fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

fn run(wall: u64, cpu: u64) -> OperatorTime {
    OperatorTime {
        cpu: ms(cpu),
        wall: ms(wall),
    }
}

fn source(driver: &DriverMeasurement) -> Arc<OperatorInstanceMeasurement> {
    driver.add_operator(0, 3, "scan", "scan", false).unwrap()
}

fn sink(driver: &DriverMeasurement) -> Arc<OperatorInstanceMeasurement> {
    driver.add_operator(1, 4, "sink", "sink", true).unwrap()
}

fn times(row: &OperatorStats) -> OperatorTimes {
    row.times().unwrap()
}

#[test]
fn reading_the_current_page_is_scheduled_time_of_its_source_only() {
    let task = TaskExecutionMeasurements::default();
    let start = Instant::now();
    let driver = task.register_driver(0, 0);
    let (scan, _) = (source(&driver), sink(&driver));

    // 2 ms of work, 100 ms for the page, 20 ms in the ready queue, 3 ms more.
    driver.record_run(run(2, 2));
    task.add_scheduled_time(ms(2));
    scan.record_call(OperatorCall::GetOutput, run(2, 2));
    task.begin_wait(&driver, start + ms(2), true, vec![scan.clone()]);
    {
        let inventory = task.drivers.lock().unwrap();
        let live = inventory.registered[&0].stats(start + ms(42));
        assert_eq!((live.scheduled, live.blocked), (ms(42), Duration::ZERO));
        assert_eq!(times(&live.operators[0]).get_output.wall, ms(42));
    }
    task.end_wait(&driver, start + ms(102));
    // The queue delay ends nothing a second time.
    task.end_wait(&driver, start + ms(122));
    driver.record_run(run(3, 3));
    task.add_scheduled_time(ms(3));
    scan.record_call(OperatorCall::GetOutput, run(3, 3));

    let (rows, drivers) = task.details();
    assert_eq!(times(&rows[0]).get_output, run(105, 5));
    assert_eq!(times(&rows[0]).blocked, Duration::ZERO);
    assert_eq!(times(&rows[1]), OperatorTimes::default());
    assert_eq!(drivers[0].cpu, ms(5));
    assert_eq!(drivers[0].scheduled, ms(105));
    assert_eq!(drivers[0].blocked, Duration::ZERO);
    assert_eq!(
        task.snapshot().scheduled_nanos,
        Some(ms(105).as_nanos() as u64)
    );
    assert_eq!(task.diagnostics().blocked, Some(Duration::ZERO));
}

#[test]
fn two_dependencies_block_two_operators_but_their_driver_once() {
    let task = TaskExecutionMeasurements::default();
    let start = Instant::now();
    let driver = task.register_driver(0, 0);
    let (scan, sink) = (source(&driver), sink(&driver));
    task.begin_wait(&driver, start, false, vec![scan, sink]);
    // An open wait is part of every reading.
    assert_eq!(task.blocked.lock().unwrap().at(start + ms(40)), ms(40));
    task.end_wait(&driver, start + ms(100));

    let (rows, drivers) = task.details();
    assert!(rows.iter().all(|row| times(row).blocked == ms(100)));
    assert_eq!(drivers[0].blocked, ms(100));
    assert_eq!(drivers[0].scheduled, Duration::ZERO);
    assert_eq!(task.diagnostics().blocked, Some(ms(100)));
    assert_eq!(task.snapshot().scheduled_nanos, Some(0));
}

#[test]
fn open_waits_of_several_drivers_add_up_and_leave_one_by_one() {
    let task = TaskExecutionMeasurements::default();
    let start = Instant::now();
    let drivers = [0, 1].map(|id| task.register_driver(id, 0));
    task.begin_wait(&drivers[0], start, false, Vec::new());
    task.begin_wait(&drivers[1], start + ms(10), false, Vec::new());
    let blocked = |at| task.blocked.lock().unwrap().at(start + ms(at));
    assert_eq!(blocked(30), ms(50));
    // Leaving closes the wait that is still open.
    task.retire_driver_at(&drivers[0], start + ms(30), UnixMillis(0));
    assert_eq!(blocked(40), ms(60));
    task.end_wait(&drivers[1], start + ms(40));
    assert_eq!(blocked(1_000), ms(60));
}

#[test]
fn a_leaving_driver_moves_its_share_once_and_keeps_only_totals() {
    let task = TaskExecutionMeasurements::default();
    let volume = DataVolume { rows: 5, bytes: 40 };
    let work = [2, 3].map(|time| {
        let driver = task.register_driver(time as i32, 4);
        let scan = source(&driver);
        scan.record_input(volume);
        scan.record_output(volume);
        scan.record_call(OperatorCall::AddInput, run(time, 1));
        scan.record_call(OperatorCall::Finish, run(1, 0));
        driver
    });
    let expect = |live: usize| {
        let (rows, drivers) = task.details();
        assert_eq!(drivers.len(), live);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].instances(), Some(2));
        assert_eq!(times(&rows[0]).add_input, run(5, 2));
        assert_eq!(times(&rows[0]).finish, run(2, 0));
        assert_eq!(times(&rows[0]).execution(), run(7, 2));
        assert_eq!(rows[0].input_rows(), Some(10));
        assert_eq!(rows[0].output_bytes(), Some(80));
        assert!(!rows[0].local_handoff());
    };
    expect(2);
    task.retire_driver(&work[0]);
    expect(1);
    task.retire_driver(&work[0]);
    expect(1);
    task.retire_driver(&work[1]);
    expect(0);
}

#[test]
fn every_driver_of_a_handoff_reports_it_until_only_totals_remain() {
    let task = TaskExecutionMeasurements::default();
    let volume = DataVolume { rows: 5, bytes: 40 };
    let drivers = [0, 1].map(|id| {
        let driver = task.register_driver(id, 4);
        let sink = sink(&driver);
        sink.record_input(volume);
        sink.record_output(volume);
        driver
    });
    for driver in &drivers {
        let (rows, live) = task.details();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].local_handoff());
        assert_eq!(rows[0].output_rows(), Some(10));
        assert!(
            live.iter()
                .all(|driver| driver.operators[0].local_handoff())
        );
        task.retire_driver(driver);
    }
    assert!(task.details().0[0].local_handoff());
}

#[test]
fn a_volume_that_no_longer_fits_is_absent_instead_of_wrong() {
    let task = TaskExecutionMeasurements::default();
    let first = task.register_driver(0, 0);
    source(&first).record_output(DataVolume {
        rows: u64::MAX,
        bytes: 1,
    });
    task.retire_driver(&first);
    source(&task.register_driver(1, 0)).record_output(DataVolume { rows: 1, bytes: 1 });
    let rows = task.details().0;
    assert_eq!(rows[0].output_rows(), None);
    assert_eq!(rows[0].output_bytes(), Some(2));
}

#[test]
fn a_position_names_the_factory_even_beside_unmeasured_ones() {
    let shapes = [
        (PipelineShape::of(1, false), 0),
        (PipelineShape::of(1, true), 1),
        (PipelineShape::of(2, false), 2),
        (PipelineShape::of(2, true), 2),
    ];
    let task = TaskExecutionMeasurements::default();
    for (id, (shape, digit)) in (0..).zip(shapes) {
        assert_eq!(shape.pipeline_id(7), 28 + digit);
        // The product exceeds a local number's own type.
        assert_eq!(shape.pipeline_id(i32::MAX), i32::MAX as u64 * 4 + digit);
        // The factory at position 0 has no plan node and no row.
        sink(&task.register_driver(id, shape.pipeline_id(7)));
    }
    let positions = task
        .details()
        .0
        .iter()
        .map(|row| {
            let position = row.position().unwrap();
            (
                position.pipeline_id,
                position.operator_id,
                row.instances().unwrap(),
            )
        })
        .collect::<Vec<_>>();
    // Different shapes stay apart although their local numbers agree.
    assert_eq!(positions, [(28, 1, 1), (29, 1, 1), (30, 1, 2)]);
}

#[test]
fn shared_counters_join_the_first_place_of_their_operator() {
    let task = TaskExecutionMeasurements::default();
    task.scan_reader_measurement(3).unwrap().reader_opened();
    for pipeline in [4, 8] {
        source(&task.register_driver(pipeline, pipeline as u64));
    }
    let (rows, truncated) = task.operator_snapshot();
    assert!(!truncated);
    assert_eq!(rows.len(), 2);
    assert!(!rows[0].counters().is_empty());
    assert!(rows[1].counters().is_empty());
}

fn timeline(task: &TaskExecutionMeasurements) -> [Option<u64>; 3] {
    let TaskDiagnostics {
        first_start_at,
        last_start_at,
        last_end_at,
        ..
    } = task.diagnostics();
    [first_start_at, last_start_at, last_end_at].map(|at| at.map(|at| at.0))
}

#[test]
fn only_the_first_run_and_the_end_of_a_started_driver_move_the_times() {
    let task = TaskExecutionMeasurements::default();
    task.execution_context_built();
    let [first, second, never] = [0, 1, 2].map(|id| task.register_driver(id, 0));
    let retire = |driver: &DriverMeasurement, at| {
        task.retire_driver_at(driver, Instant::now(), UnixMillis(at));
    };
    assert_eq!(timeline(&task), [None; 3]);
    task.driver_first_run_at(&first, UnixMillis(10));
    task.driver_first_run_at(&second, UnixMillis(20));
    task.driver_first_run_at(&first, UnixMillis(35));
    retire(&first, 40);
    // The Task still runs: this is the last end so far.
    assert_eq!(timeline(&task), [Some(10), Some(20), Some(40)]);
    retire(&second, 90);
    retire(&never, 95);
    task.settle_timeline_at(UnixMillis(120));
    assert_eq!(timeline(&task), [Some(10), Some(20), Some(90)]);
}

#[test]
fn the_end_of_the_task_fills_only_what_its_context_never_observed() {
    let task = TaskExecutionMeasurements::default();
    task.settle_timeline_at(UnixMillis(70));
    assert_eq!(timeline(&task), [None; 3], "no context, no times");

    let task = TaskExecutionMeasurements::default();
    task.execution_context_built();
    let driver = task.register_driver(0, 0);
    task.driver_first_run_at(&driver, UnixMillis(20));
    task.settle_timeline_at(UnixMillis(70));
    assert_eq!(timeline(&task), [Some(20), Some(20), Some(70)]);
    // Work that stops after the Task was already terminal still counts.
    task.retire_driver_at(&driver, Instant::now(), UnixMillis(120));
    assert_eq!(timeline(&task), [Some(20), Some(20), Some(120)]);

    let task = TaskExecutionMeasurements::default();
    task.execution_context_built();
    task.settle_timeline_at(UnixMillis(70));
    assert_eq!(timeline(&task), [Some(70); 3]);
}

#[test]
fn cpu_is_split_by_call_only_while_both_timers_are_on() {
    use super::super::TaskCpuTimers;
    let burn = || {
        let start = Instant::now();
        while start.elapsed() < ms(3) {
            std::hint::spin_loop();
        }
    };
    for (task_timer, operators) in [(true, true), (true, false), (false, true)] {
        let task = TaskExecutionMeasurements::new(TaskCpuTimers {
            task: task_timer,
            operators,
        });
        let (time, timing, total) = super::super::measure_call(Some(&task), || {
            let mut clock = CallClock::start(&task);
            burn();
            clock.lap(&task)
        });
        timing.unwrap();
        assert!(time.wall >= ms(3) && total.wall >= time.wall);
        assert_eq!(time.cpu > Duration::ZERO, task_timer && operators);
        assert_eq!(total.cpu > Duration::ZERO, task_timer);
        assert_eq!(task.snapshot().cpu_time_nanos.unwrap() > 0, task_timer);
    }
}

#[test]
fn buffered_bytes_count_each_live_output_once() {
    struct Held(u64);
    impl super::super::OutputBuffer for Held {
        fn buffered_bytes(&self) -> u64 {
            self.0
        }
    }
    let task = TaskExecutionMeasurements::default();
    let [first, second] = [3, 4].map(|bytes| Arc::new(Held(bytes)));
    let bind = |buffer: &Arc<Held>| {
        let buffer = Arc::downgrade(buffer);
        task.bind_output_buffer(buffer);
    };
    bind(&first);
    bind(&first);
    bind(&second);
    assert_eq!(task.diagnostics().buffered_bytes, Some(7));
    drop(second);
    assert_eq!(task.diagnostics().buffered_bytes, Some(3));
}
