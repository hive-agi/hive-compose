(ns hive-compose.promote.fixture-evidence
  "Pure: the versioned fixture identity and the readiness/runtime evidence
   facts one scoped run records (plan 20261128195557-2102d684, task
   infrastructure-fixture).

   A FixturePlan names what a run must run and what it must be able to
   observe. It is versioned data, pinned by content: the same pins and the
   same served assets always fingerprint the same, so a report says which
   fixture produced it instead of which checkout it happened to run from.

   An Observation is the evidence of one run against that plan:

     {:fixture/identity  {:fixture/id :fixture/version :fixture/fingerprint
                          :fixture/pins :fixture/served-digest}
      :fixture/observed-at ms
      :fixture/plan-valid? bool
      :fixture/readiness {:readiness/ready? bool
                          :readiness/required [service]
                          :readiness/not-ready {service row}}
      :fixture/sensors   {sensor {:sensor/status :available|:unavailable
                                 |:dependency-failed
                                 :sensor/reason :sensor/detail?}}
      :fixture/joins     [join]
      :fixture/readbacks [readback]
      :fixture/refusals  [holder]
      :fixture/verdict   :ready|:incomplete|:refused}

   The distinction the plan asks for is carried as data, never collapsed:

   - `:unavailable` is an ABSENT SENSOR: nothing in this run could have
     produced the evidence (no trace store configured, no browser harness, no
     readback source declared). The expectation is unmeasured.
   - `:dependency-failed` is a PRESENT SENSOR whose dependency did not
     answer (Tempo unreachable, a service not running, a refused HTTP call).
     Something was asked and it failed.

   Both make the verdict `:incomplete`, and each says which of the two it is,
   so a diagnosis never blames a dependency for a sensor that was never
   there.

   Readiness and refusal reuse the existing seams rather than restating them:
   `promote.stack-run/not-ready` for the health rows and
   `promote.ownership/holders` for a live section that already holds what
   this run would start.

   No IO: the pipeline gathers probes, logs and traces; this namespace folds
   them into facts."
  (:require [clojure.string :as str]
            [hive-compose.promote.ownership :as ownership]
            [hive-compose.promote.stack-run :as stack-run]
            [hive-compose.promote.why :as why]
            [hive-dsl.result :as r]
            [malli.core :as m])
  (:import (java.security MessageDigest)))

;; SPDX-License-Identifier: MIT

(def version
  "The plan format this namespace reads. A plan naming another version is
   refused rather than half-read."
  "1")

(def unavailable
  "Error categories that mean the sensor does not exist in this run: an
   absence, not a failure."
  #{:compose/no-trace-query
    :compose/not-configured
    :compose/no-browser-harness
    :compose/no-readback
    :compose/no-sensor})

;; ---------------------------------------------------------------- plan

(def FixturePlan
  "A versioned fixture plan: what a run runs and what it must observe."
  [:map
   [:fixture/version [:enum "1"]]
   [:fixture/id [:string {:min 1}]]
   [:fixture/pins [:map-of [:string {:min 1}] [:string {:min 1}]]]
   [:fixture/endpoint [:string {:min 1}]]
   [:fixture/services [:vector [:string {:min 1}]]]
   [:fixture/required-sensors [:vector [:enum :http :browser :trace :logs :postgres]]]
   [:fixture/served-assets
    {:optional true}
    [:vector [:map
              [:path [:string {:min 1}]]
              [:sha256 [:string {:min 1}]]
              [:bytes {:optional true} :int]]]]
   [:fixture/owner {:optional true} [:string {:min 1}]]])

(defn plan-problems
  "[{:path [k] :type kw}] of FixturePlan `plan`; empty when it is valid.
   malli's explain is a map with an :errors seq, not a seq of problems."
  [plan]
  (if (m/validate FixturePlan plan)
    []
    (mapv (fn [e] {:path (vec (or (:path e) [])) :type (:type e)})
          (:errors (m/explain FixturePlan plan)))))

(defn valid-plan? [plan] (m/validate FixturePlan plan))

;; ---------------------------------------------------------------- identity

(defn- digest
  "The sha256 (lower-case hex) of `s`, UTF-8."
  [^String s]
  (let [md (MessageDigest/getInstance "SHA-256")]
    (str/join (map #(format "%02x" %) (.digest md (.getBytes s "UTF-8"))))))

(defn pins-canonical
  "`pins` as one stable line: keys sorted, `k=v` joined by newline. Equal
   maps always render equal, so a fingerprint never moves with map order."
  [pins]
  (str/join "\n" (for [[k v] (sort-by (comp str key) pins)] (str k "=" v))))

(defn assets-canonical
  "`assets` as sorted `path:sha256:bytes` lines."
  [assets]
  (str/join "\n" (for [{:keys [path sha256 bytes]} (sort-by :path assets)]
                   (str path ":" sha256 ":" (or bytes "-")))))

(defn fingerprint
  "`sha256:<hex>` of the plan's pins and served assets: the identity a report
   quotes. A change to any pin or asset moves it; reordering does not."
  [{:fixture/keys [pins served-assets]}]
  (str "sha256:"
       (digest (str (pins-canonical pins) "\n--\n" (assets-canonical served-assets)))))

(def ^:private module-asset
  "The served asset whose digest a report quotes beside the pins: the
   per-feature module bundle, not the app's own entry bundle, so the value
   moves when the page under test is rebuilt. `path-match` overrides it."
  #"(^|/)mod-[^/]*\.js$")

(defn served-digest
  "The sha256 of the served module asset in `assets`, or nil when none
   matches `path-match`: the second, independent identity check beside the
   pins. Deterministic: the first match by sorted path."
  ([assets] (served-digest assets module-asset))
  ([assets path-match]
   (some :sha256 (filter #(re-find path-match (str (:path %))) (sort-by :path assets)))))

(defn plan-identity
  "Result<identity map> of plan `plan`: id, version, fingerprint, pins and
   the served digest. An invalid plan is :compose/fixture-plan-invalid,
   carrying the version the plan named and the version this adapter reads."
  [plan]
  (if-not (valid-plan? plan)
    (r/err :compose/fixture-plan-invalid
           {:problems (plan-problems plan)
            :version (get plan :fixture/version)
            :expected version})
    (r/ok {:fixture/id (:fixture/id plan)
           :fixture/version (:fixture/version plan)
           :fixture/fingerprint (fingerprint plan)
           :fixture/pins (:fixture/pins plan)
           :fixture/served-digest (served-digest (:fixture/served-assets plan))
           :fixture/endpoint (:fixture/endpoint plan)})))

;; ---------------------------------------------------------------- sensors

(defn classify
  "The sensor row of probe `res` (a hive-dsl Result or nil).

   nil                     -> :unavailable (never collected: an absent sensor)
   ok                      -> :available
   error in `unavailable`  -> :unavailable (the sensor does not exist here)
   any other error         -> :dependency-failed (asked, and it failed)"
  [res]
  (cond
    (nil? res)
    {:sensor/status :unavailable :sensor/reason :not-collected}

    (r/ok? res)
    {:sensor/status :available}

    (contains? unavailable (:error res))
    {:sensor/status :unavailable
     :sensor/reason (:error res)
     :sensor/detail (dissoc res :error)}

    :else
    {:sensor/status :dependency-failed
     :sensor/reason (:error res)
     :sensor/detail (dissoc res :error :category)}))

(defn sensors
  "{sensor row} of `probes` ({sensor Result|nil}), keeping only the sensors
   the plan requires plus any extra the caller collected."
  [probes]
  (into (sorted-map) (map (fn [[k v]] [k (classify v)])) probes))

(defn absent
  "[sensor] the plan requires and no probe was supplied for: an absence the
   verdict must report rather than treat as a failure."
  [plan probes]
  (vec (sort (remove #(contains? probes %) (:fixture/required-sensors plan)))))

;; ---------------------------------------------------------------- readiness

(defn required-services
  "The services readiness must see, in plan order, distinct."
  [plan] (vec (distinct (:fixture/services plan))))

(defn readiness
  "{:readiness/ready? :readiness/required :readiness/not-ready} of `health`
   ({service {:state :health}}) against the plan's services, using
   `stack-run/not-ready` so the rule is the same one a stack run uses."
  [plan health]
  (let [services (required-services plan)
        missing (stack-run/not-ready (or health {}) services)]
    {:readiness/ready? (empty? missing)
     :readiness/required services
     :readiness/not-ready (into (sorted-map) missing)}))

;; ---------------------------------------------------------------- joins

(defn- attr [span k] (get (:span/attrs span) k))

(defn trace-joins
  "[join] of `traces` (promote.trace Trace values) for run `run` and
   `test-ids`: one row per (trace, test id) whose spans carry BOTH
   hive.run.id = run and test.id = that id. A trace recorded under another
   run, or carrying another test's id, is excluded, so a join never lends
   evidence across runs."
  [traces {:keys [run test-ids]}]
  (let [wanted (set test-ids)]
    (vec (for [t traces
               :let [spans (:trace/spans t)
                     runs (set (keep #(attr % "hive.run.id") spans))]
               :when (contains? runs run)
               test-id (sort (distinct (keep #(attr % "test.id") spans)))
               :when (contains? wanted test-id)]
           {:join/source :trace
            :join/run run
            :join/test-id test-id
            :join/trace-id (:trace/id t)
            :join/spans (count spans)
            :join/errors (count (filter #(= :error (:span/status %)) spans))}))))

(defn log-joins
  "[join] of `logs` ({service text}) for `test-ids`, lines kept only inside
   `window` (widened by `slack-ms`) when one is given, so a log join covers
   the case's own time. One row per (service, test id) with the matching
   lines, trimmed to `max-lines`."
  [logs {:keys [run test-ids window slack-ms max-lines]
         :or {max-lines 20}}]
  (let [wanted (set (map str test-ids))]
    (vec (for [[svc text] (sort-by key logs)
               :let [text (if window (str/join "\n" (why/log-window text window (or slack-ms why/default-slack-ms)))
                             (str text))]
               test-id (sort wanted)
               :let [lines (filterv #(str/includes? % test-id) (str/split-lines text))]
               :when (seq lines)]
           {:join/source :log
            :join/run run
            :join/test-id test-id
            :join/service svc
            :join/lines (count lines)
            :join/excerpt (vec (take max-lines lines))}))))

;; ---------------------------------------------------------------- readbacks

(defn readback
  "A readback row: an INDEPENDENT observation of the same fact, and whether
   it agrees with the expectation. `expected` and `observed` are whatever the
   target's own reader returned (a row, a count, a rendered value); the row
   records `:readback/agree?` and never re-derives the expectation from the
   observation.

   `sensor` is the probe Result that produced the observation: a nil or
   unavailable probe leaves the readback :unavailable (unmeasured), a failed
   one :dependency-failed.

   A readback is correlated evidence like a join, so it carries the run and
   the test/operation ids it answers for: `:readback/run` and
   `:readback/test-id` are recorded as given and are never inferred from the
   observation, which would let the evidence name its own case."
  [{:keys [id expected observed sensor source run test-id]}]
  (let [s (classify sensor)]
    (cond-> {:readback/id id
             :readback/source (or source :api)
             :readback/run run
             :readback/test-id test-id
             :readback/expected expected
             :readback/observed observed
             :readback/sensor-status (:sensor/status s)}
      (= :available (:sensor/status s))
      (assoc :readback/agree? (= expected observed))

      (not= :available (:sensor/status s))
      (assoc :readback/unmeasured (:sensor/status s)
             :readback/reason (:sensor/reason s)))))

(defn readbacks
  "[readback] of `rows` ([{:id :expected :observed :sensor :source :run
   :test-id}]). `defaults` ({:run :test-id}) fill only a row that names
   neither, so a row's own ids always win and the run the evidence belongs
   to is carried even when the caller set it once for the whole run."
  ([rows] (readbacks rows {}))
  ([rows defaults]
   (mapv #(readback (merge (select-keys defaults [:run :test-id]) %)) rows)))

;; ---------------------------------------------------------------- refusal

(defn scope-refusal
  "Result<[holder]>: refuse to prepare fixture `plan` when a LIVE section
   other than `self` already holds any of the plan's services in compose
   project `project`. Reuses `ownership/holders`, so the answer names the
   section, its agents and the services — the same rows `up` refuses with.

   An empty answer is :ok []; a live holder is :compose/fixture-scope-held
   and nothing is prepared. Preparing a fixture never takes a container from
   under a running section."
  [active {:keys [self project]} services]
  (let [found (ownership/holders (or active {}) self project services)]
    (if (empty? found)
      (r/ok [])
      (r/err :compose/fixture-scope-held
             {:project project
              :self self
              :holders (mapv #(select-keys % [:section :agents :services]) found)
              :message (str "another live section holds what this fixture would start: "
                            (ownership/describe found)
                            ".")}))))

;; ---------------------------------------------------------------- verdict

(defn verdict
  "{:fixture/verdict :fixture/missing :fixture/unmeasured :fixture/failed} of
   an observation.

   :refused     a live section holds the scope (nothing was prepared)
   :incomplete  a required sensor is not :available; `:fixture/unmeasured`
                lists the absent ones, `:fixture/failed` the dependency
                failures
   :ready       every required sensor answered and readiness holds"
  [{:fixture/keys [sensors readiness refusals plan-valid?]} required]
  (let [rows (select-keys sensors required)
        absent- (vec (sort (for [[k v] rows :when (= :unavailable (:sensor/status v))] k)))
        failed (vec (sort (for [[k v] rows :when (= :dependency-failed (:sensor/status v))] k)))]
    (cond
      (seq refusals) {:fixture/verdict :refused}
      (not plan-valid?) {:fixture/verdict :incomplete :fixture/unmeasured [] :fixture/failed [:fixture/plan]}
      (or (seq absent-) (seq failed)) {:fixture/verdict :incomplete
                                       :fixture/unmeasured absent-
                                       :fixture/failed failed}
      (not (:readiness/ready? readiness)) {:fixture/verdict :incomplete
                                           :fixture/unmeasured []
                                           :fixture/failed [:readiness]}
      :else {:fixture/verdict :ready})))

;; ---------------------------------------------------------------- observation

(defn observation
  "The evidence of one run against plan `plan`. `in`:
     :health     {service {:state :health}}   the engine's service rows
     :probes     {sensor Result|nil}          one per required sensor
     :traces     [Trace]                      optional, promote.trace shape
     :logs       {service text}               optional
     :run        the stack/test run id the joins are scoped to
     :test-ids   the case ids the joins may match
     :window     [start-ms end-ms]            optional, for the log join
     :readbacks  [{:id :expected :observed :sensor :source}]
     :active     the active map, when a scope refusal is asked for
     :self       this run's section id, with :project
     :project    the compose project of the fixture
     :now        epoch ms (defaults to the clock)

   The plan's own required sensors drive the verdict; joining is scoped to
   `:run` so no other run's trace or log can satisfy a check."
  [plan {:keys [health probes traces logs run test-ids window readback-rows active self project now]
         :as in}]
  (let [id (plan-identity plan)
        sens (sensors probes)
        absent- (absent plan probes)
        ^java.util.Map sens (into sens (map (fn [k] [k {:sensor/status :unavailable
                                                        :sensor/reason :not-collected}]))
                           absent-)
        sens (into (sorted-map) sens)
        ready (readiness plan health)
        refus (when (contains? in :active)
                (let [res (scope-refusal active {:self self :project project} (required-services plan))]
                  ;; r/err merges its data into the result map, so the holders
                  ;; are at the top level, not under :err
                  (if (r/err? res) (:holders res) [])))
        obs (cond-> {:fixture/identity (if (r/ok? id) (:ok id) {:fixture/id (:fixture/id plan)
                                                                :fixture/version (:fixture/version plan)})
                     :fixture/plan-valid? (boolean (r/ok? id))
                     :fixture/observed-at (or now (System/currentTimeMillis))
                     :fixture/readiness ready
                     :fixture/sensors sens
                     :fixture/joins (vec (concat (when traces (trace-joins traces {:run run :test-ids test-ids}))
                                                 (when logs (log-joins logs {:run run :test-ids test-ids
                                                                             :window window}))))
                     :fixture/readbacks (readbacks (or readback-rows []) {:run run})
                     :fixture/refusals (vec (or refus []))}
              (r/err? id) (assoc :fixture/plan-problems (plan-problems plan)))]
    (merge obs (verdict obs (:fixture/required-sensors plan)))))
