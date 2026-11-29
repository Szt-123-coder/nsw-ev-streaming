# Data generation assumptions and sensitivity checks

## Purpose and scope

The submitted dataset is a reproducible stream-processing workload, not a
prediction of actual charger demand or an operator's observed tariff. The
instructor generator is unchanged. Its SHA-256 is
`5db5579ff135b8d137dde2b44d630747e8be2351b3560614a6444f88c6a39167`.
The input and output hashes are recorded in `data/generated/generation_manifest.json`.

## Why these inputs and parameters were used

| Choice | Rationale and consequence |
| --- | --- |
| All 431 A1 DC station groups | Retains A1 station IDs, coordinates and lineage. DC groups match the instructor's fast-charging model. Physical-site uniqueness is inherited, not independently established. |
| One day, 14 September 2026 | A complete cached historical AEMO NSW1 day supplies all 24 wholesale hours and 431 x 24 = 10,344 station-hour prices. The resulting 5,138 sessions meet the required approximate volume without treating this Monday as representative of a year. |
| Seed 5339 | Fixes the pseudorandom sequence so the workload can be reproduced. A seed provides repeatability, not evidence of empirical accuracy. |
| Five-minute meter samples | Reduces publication volume while retaining within-session progress. The event builder retains each session's final energy reading, including sessions ending after the generation day. |
| Maximum source plug count per group | Multiple A1 reports can describe overlapping equipment. Taking the maximum avoids assuming reports are disjoint and summing the same plugs twice. It may undercount a site whose records describe distinct equipment. The selected inputs contain 1,646 connectors; no missing-count fallback was used. |
| Maximum observed DC rating | The generator accepts one rating for a site's connectors. A source-derived maximum supplies that required value without inventing a connector inventory. Lower-rated connectors can consequently be overstated. Two groups have differing ratings across DC source records; rating ranges within individual records create additional uncertainty. No missing-power fallback was used. |
| Sydney-prefixed SA4 labels define urban | A deterministic, auditable proxy for the generator's two demand profiles, not an official urban/rural classification. It yields 243 urban groups / 794 connectors and 188 regional groups / 852 connectors. Newcastle, Illawarra and Central Coast illustrate the proxy's limitations. |
| Fixed AEST and UTC events | Matches the generator's naive model clock and the selected September date. UTC envelopes remove timezone ambiguity downstream; the fixed-offset model must not be generalized to summer daylight saving. |

## Instructor model parameters actually used

The default hypothetical retail price is
`clip(base + 1.0 * (hourly_wholesale - period_mean) + peak_adder, 0.20, 1.20)`
AUD/kWh, rounded to cents. `peak_adder` is AUD 0.10/kWh from 16:00 inclusive
to 21:00 exclusive. AEMO RRP is converted from AUD/MWh to AUD/kWh, and its
period-ending five-minute observations are assigned to the preceding interval
before hourly averaging. This is a hypothetical dynamic tariff; it is not a
claim that an actual charging network charges these prices.

The inherited demand model uses 4 urban / 3 regional arrival attempts per
connector-day, a time-of-day profile, an urban weekday evening multiplier,
and price elasticity -0.5. Attempts on busy connectors are lost. The vehicle
mix, arrival SoC of 20-55%, target SoC centred on 74%, taper, current limits,
and 0.40-0.80 derating are approximations in the instructor model. We retain
these defaults to keep the supplied model reproducible instead of fitting
unsupported parameters to the desired event count.

The supplied target SoC uses a Gaussian mean of 0.74 and standard deviation
0.08, constrained by the starting SoC and a 0.98 upper bound. Physics is
integrated at one-minute steps, with a four-hour charging-loop cap; telemetry
is sampled every five minutes in this run. After charging, plugged-in idle
time is exponential with a three-minute mean. These inherited settings provide
non-constant within-session curves and distinguish energy delivery from connector
occupancy; they were not estimated from the A1 station list. Occupancy therefore
lasts until the unplug/session-end event even if charging has already stopped.

Energy is cumulative kWh, power is instantaneous kW, SoC is percent and costs
are AUD. The start tariff is used for the entire session. Consequently a
later price update changes the displayed current price without retrospectively
changing the session's agreed tariff. Session-end energy is counted once;
cumulative meter values are never summed as separate consumption.

## Checks on the actual baseline

The price range is AUD 0.39-0.91/kWh (mean 0.664919). Urban sessions average
32.33 minutes / 25.19 kWh, and regional sessions average 27.39 minutes /
25.30 kWh. The instructor's embedded reference benchmarks are 27.3 minutes /
27.0 kWh and 25.9 minutes / 24.5 kWh respectively. The urban duration is
about 18.4% above that benchmark: the original generator's example calibration
does not establish that this different charger mix is calibrated. These are
descriptive comparisons with the generator's documented benchmarks, not an
independent re-estimation of the underlying ARENA study.

## Additional sensitivity checks on 1 November 2026

The same unchanged generator, cache, date, seed and sampling interval were run
against two alternative input files under `validation/model_justification_20261101/`.
These alternatives do not replace any submitted baseline input or event.

| Scenario | Input change | Sessions | Total energy |
| --- | --- | ---: | ---: |
| Submitted baseline | Original station input | 5,138 | 129,668.43 kWh |
| Broader urban proxy | Classify 38 Newcastle and Lake Macquarie, Illawarra and Central Coast groups as urban | 5,193 | 131,140.25 kWh |
| Lower source rating | Use the minimum positive source `power_min_kw` at the five affected groups | 5,138 | 129,667.35 kWh |

The broader urban case changes total session count by +1.07% and total energy
by +1.14%; the lower-rating case changes total energy by -1.08 kWh. Prices are
byte-identical in both alternatives for this dataset. All scenarios still
produce 10,344 hourly prices and approximately the required session volume.
This supports workload sufficiency for these two alternatives, not the truth
of the original proxy or negligible effects at every individual station.

Because the generator shares one random-number stream across sites, an input
change can alter subsequent random draws. These are whole-run scenario
comparisons, not paired causal estimates of a site's marginal effect.
One date and one seed do not support population confidence intervals.

For reproduction, run the unchanged vendor script with the scenario's
`stations_input.csv`, `--start 2026-09-14 --days 1 --seed 5339 --meter-every 5`,
using the corresponding `generated/aemo_cache/` and a new output directory.
`changes.json`, `baseline_summary.json`, `sensitivity_summary.json`, CSVs and
stdout retain the exact scenario inputs, outputs and hashes.
