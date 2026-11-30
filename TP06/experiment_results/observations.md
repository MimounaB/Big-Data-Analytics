**## Experiment A: Processing Time Trigger**



**- Trigger interval: 5 seconds.**

**- Several micro-batches were executed.**

**- The output showed updated counts for each department.**

**- Some batches produced no new output.**

**- Spark reported that batches were falling behind.**

**- The actual batch processing time was approximately 30 seconds,**

&#x20; **which was longer than the configured 5-second trigger interval.**



**Conclusion:**

**The processing-time trigger controls the scheduling interval,**

**but it does not guarantee that each batch will be completed**

**within that interval.**



**## Experiment B: Changing Window Length**



**- Changed the window duration from 1 minute to 2 minutes.**

**- Used a separate checkpoint: `./checkpoint/experiment\_B`.**

**- New events were grouped into the same 2-minute window (22:20–22:22).**

**- Computer Science count increased from 1 to 2.**

**- Mathematics and Physics counts increased from 1 to 2.**

**- Empty batches appeared when no new aggregate updates were available.**



**\*\*Observation:\*\* Increasing the window length groups events over a longer time interval. This can combine events that would belong to separate windows when using a shorter duration.**



### Experiment C: Sliding Windows

- Window duration: 2 minutes.
- Slide duration: 1 minute.
- Used a separate checkpoint: `./checkpoint/experiment_C`.

**Observations:**
- Spark created overlapping 2-minute windows every 1 minute.
- Some events were counted in more than one window because the windows overlap.
- For example, Computer Science appeared in windows 23:23–23:25 and 23:24–23:26.
- Batch 0 displayed only the first 20 rows.
- Empty batches appeared when no aggregate updates were available.

**Conclusion:** Sliding windows allow continuous monitoring over overlapping time intervals. Unlike non-overlapping windows, an event may contribute to multiple windows.


### Experiment D: Changing Watermark

- Watermark duration changed from 30 seconds to 2 minutes.
- Window duration remained 1 minute.
- Used a separate checkpoint: `./checkpoint/experiment_D`.

**Observations:**
- Spark successfully processed the existing Kafka events.
- New events were processed in subsequent batches.
- Department counts increased as new check-in events arrived.
- Empty batches appeared when no aggregate updates were available.

**Conclusion:** The watermark defines how long Spark waits for late events before considering old windows eligible for state cleanup. A longer watermark allows more time for late-arriving events, but may retain aggregation state longer.


### Experiment E – Recovery

- A separate checkpoint directory (`./checkpoint/experiment_E`) was used.
- Before restarting, Spark processed existing Kafka events and new incoming events.
- The streaming query was stopped and restarted using the same checkpoint directory.
- After restarting, Spark continued with Batch 4 and Batch 5 instead of replaying all previous Kafka messages from Batch 0.
- New events were successfully processed after recovery.

**Conclusion:** Checkpointing preserves streaming progress and state, allowing Spark Structured Streaming to resume processing after a restart without replaying all previously processed Kafka data.


### Task 5 – Late Check-in Alert

- The Spark query identifies check-in events occurring after 08:15 local campus time.
- The producer generates UTC timestamps, while Spark uses the `Africa/Algiers` timezone (UTC+1).
- The query extracts the hour and minute from `event_ts` and filters late check-ins.
- The output displays `studentId`, `department`, and `eventTime`.
- The query successfully identified late check-in records from the Kafka topic.

**Conclusion:** Event time is more appropriate than processing time because it represents when the check-in actually occurred, independently of network delays or the time taken by the consumer to receive the record.



### Task 6 – Flink SQL: Event-Time Window Analysis

**1. Which field defines event time?**

The `eventTime` field defines event time. It is declared as `TIMESTAMP(3)` and represents when the event actually occurred.

**2. What does the watermark declaration mean?**

The watermark is defined as `eventTime - INTERVAL '30' SECOND`. This means that Flink allows a 30-second delay for late-arriving events before considering previous event-time periods complete.

**3. What is the duration of each tumbling window?**

Each tumbling window has a duration of one minute, as specified by `INTERVAL '1' MINUTE`. Tumbling windows are consecutive and non-overlapping.

**4. Why are window_start and window_end useful in the output?**

They identify the beginning and end of each time window. They help determine the period covered by each aggregation and make it easier to analyze and compare check-in counts over time.