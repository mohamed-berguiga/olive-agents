# Smart irrigation: a streaming pipeline with an LLM agent

Big Data II · Mini-project · Pair: _______ / _______

## 1 · Architecture

```
simulator (24 sensors) → Kafka soil-readings → Spark Structured Streaming → Kafka plot-status → monitoring agent → Kafka agent-reports → farmer
                                                      ↓                                              ↑
                                               Parquet archive  →  question-answering agent     semantic layer (plots.json + rule)
```

- **Kafka**: carries the messages between the steps (topics `soil-readings`, `plot-status`, `agent-reports`).
- **Spark** (`stream_job.py`): every 10 minutes, average and minimum moisture of each plot (watermark of 10 minutes), sent to `plot-status`; all raw readings archived in Parquet.
- **Semantic layer** (`semantic.py`, `plots.json`): a Python rule gives the state: `sensor_fault` (a value ≤ 1 %), `dry`, `wet` or `ok` (compared with the range of the plot).
- **Monitoring agent** (`agent_monitor.py`): LangChain `create_agent` + Qwen 2.5 (Ollama). Called only when the state of a plot changes. Tools: `get_plot_info`, `get_rain_forecast`. Writes a `PlotReport` (plot, level, message, ONE recommendation). It never opens a valve.
- **Question-answering agent** (`agent_qa.py`): tools `daily_moisture(plot_id)` and `driest_plots(day)`, which read the Parquet archive with pandas.
- **Bonus**: the agent checks `get_rain_forecast` before advising irrigation.

**Tests:** 3/3 with the fake model · 3/3 with Qwen (qwen2.5:3b).

**Run:** simulator for 150 s (25 h of farm time) → 683 messages in `plot-status`, all with `n_readings = 4`; Parquet archive in `data/readings` (days 2026-07-01 and 2026-07-02).

## 2 · Reports of the monitoring agent

S18 breaks (P5):
```
[ALERT] P5 · Sensor fault detected in plot P5. Average moisture 19.1%, minimum moisture 0.0%. No irrigation recommended.
    → Check sensor in P5
[ALERT] P5 · Sensor fault detected in plot P5. Average moisture 20.6%, minimum 0.0%. No irrigation recommendation.
    → Check sensor S18 in plot P5
```
P3 becomes dry (bonus: 12 mm of rain expected, so no irrigation):
```
[ALERT] P3 · Plot P3 is dry with average moisture at 21.9% and minimum at 19.4%. No irrigation recommended as rain is expected.
    → no action
```
Other reports observed (see Question 5):
```
[INFO] P5 · average moisture 26.9 %, minimum moisture 25.4 %, state is ok
    → no action
[ALERT] P5 · Sensor fault detected. Current moisture is very low.
    → Check sensor V5
[INFO] P3 · Average moisture is within the normal range of 20.9% to 22.6%
    → No action
```

## 3 · Answers

**Question 1. Why do we need a watermark?**
A window is only final when Spark knows no more readings will arrive for it. The watermark tells Spark how long to wait for late readings (10 minutes); after that the window is closed, sent once to `plot-status` (append mode), and its state is removed from memory. Without a watermark, Spark cannot know when a window is finished: in append mode it would never send a result, and the state of all the windows would grow in memory forever.

**Question 2. Why is the state decided by a Python rule, not by the LLM?**
The rule is exact, always gives the same answer for the same numbers, is fast, and can be tested (the 3 scenarios). An LLM can make mistakes with numbers, or give different answers at each run. The LLM is used only for what it does well: explaining the state in simple words to the farmer.

**Question 3. Why is the agent called only when the state changes?**
An LLM call takes 10–30 s on a laptop, and Spark sends 6 messages every 10 minutes of farm time (every second in the simulation): the agent could not follow. It would also repeat the same report again and again. The farmer only needs to be told when something changes.

**Question 4. The average moisture of P5 after S18 breaks.**
S18 sends 0.0, and this value is counted in the average: (≈27 + ≈27 + ≈27 + 0) / 4 ≈ 20 %. In our run the average of P5 went from ≈ 27 % to 19.1–20.9 %, around and even below its minimum (20 %), although the soil is not dry. Only the `sensor_fault` rule (minimum ≤ 1 %, checked first) prevents the plot from being seen as `dry`. Fix: in the Spark job, do not count the values ≤ 1 % in the average (for example `F.avg(F.when(F.col("soil_moisture") > 1, F.col("soil_moisture")))`), and still report the broken sensor separately.

**Question 5. One limit of our agents (observed).**
- **The small LLM invents or mixes numbers.** For P3 (normal range 22–38 %), one report says "within the normal range of 20.9% to 22.6%": it took the numbers of the window as the range. Another report says "Check sensor V5": V5 is the valve, not a sensor. Qwen 3B also sometimes forgot to return the `PlotReport` (in the tests), so `analyse` asks again up to 3 times.
- **Repeated reports.** Spark sends the windows of one micro-batch in no particular order, so an old window (`ok`) can arrive after a newer one (`sensor_fault`). The state of P5 goes ok → sensor_fault → ok → sensor_fault…, and the agent wrote 13 reports instead of 2. It is also slow: a few seconds per report on CPU only.

**Question 6. Part C: 3 questions and answers.**
Tools: `daily_moisture(plot_id)` and our tool `driest_plots(day)` (plots of a day sorted from the driest to the wettest).

1. Q: *Which plot was the driest on 2026-07-01?* — A: "On 2026-07-01, plot P6 was the driest with an average soil moisture of 24.0%."
2. Q: *How did the moisture of P3 change?* — A: "The moisture of plot P3 changed with an average of 24.5% on the first day and 17.2% on the second day."
3. Q: *What was the minimum moisture of P5 on 2026-07-01?* — A: "The minimum moisture of P5 on 2026-07-01 was 0.0%."

Answers 2 and 3 match the archive. **Answer 1 is misleading**: P6 and P5 are tied at 24.0 %, and the average of P5 is pulled down by the broken sensor S18 (0.0). Answer 3 is "right" for the data but wrong for the soil: 0.0 % is the broken sensor, not the real moisture. The agent reads raw numbers: it does not know about broken sensors, nor that each variety has its own normal range (P3 at 24.5 % is the closest to its minimum of 22 %).
