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
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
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

(def ^:private identity-attrs
  "The span attributes that carry a check's identity, in the producer's own
   vocabulary: the operation the run drove, the artifact revision it was
   written against, and (optionally) the request id."
  {"hive.operation" :operation
   "hive.artifact.revision" :revision
   "hive.request.id" :request})

(def ^:private slash-name
  "A name that reads as a qualified keyword once its leading colon is gone:
   `flowers/create-item` or `:flowers/create-item`. An operation, request or
   test id is written this way by instrumentation, and the evidence reader
   compares it as a keyword."
  #"^:?([A-Za-z][A-Za-z0-9_.-]*)/([A-Za-z][A-Za-z0-9_.-]*)$")

(def ^:private integer-text #"^-?[0-9]+$")

(defn observed-value
  "`v` read off a span attribute or log field in the type the evidence reader
   compares: integer text becomes a long (a revision must compare as a
   NUMBER, not \"7\" vs 7), a slash-qualified name becomes a keyword (so an
   operation compares against :check/operation), and anything else stays its
   string."
  [v]
  (cond
    (nil? v) nil
    (integer? v) (long v)
    (number? v) (long v)
    (keyword? v) (let [n (name v)] (if (namespace v) v (keyword n)))
    :else (let [s (str v)]
            (cond
              (re-matches integer-text s) (parse-long s)
              (re-matches slash-name s) (keyword (str/replace s #"^:" ""))
              :else s))))

(defn- span-owned-attrs [span]
  (get span :span/own-attrs (:span/attrs span)))

(defn span-correlation
  "The SELF-CONTAINED observed tuple ONE span carries: its run, case and the
   identity of the operation it drove, every field read off that same span's
   attributes. A field the span does not carry is nil -- it is never borrowed
   from a neighbouring span.

   This is the whole of the anti-synthesis rule: identity is only ever read
   per span, so a tuple cannot be assembled from two requests or two runs."
  [span]
  (let [a (span-owned-attrs span)
        raw #(some-> (get a %) str)]
    {:run (raw "hive.run.id")
     :test-id (raw "test.id")
     :operation (observed-value (get a "hive.operation"))
     :revision (observed-value (get a "hive.artifact.revision"))
     :request (observed-value (get a "hive.request.id"))}))

(defn group-identity
  "Collapse the identity fields of several anchors, FAILING CLOSED.

   A field every anchor agrees on is the observed value. A field two anchors
   disagree on is CONTRADICTORY: it is withheld and named under
   :identity/conflict, because picking one would let the producer assert an
   identity the evidence does not support. Missing is likewise not guessed."
  [anchors]
  (reduce (fn [acc [k f]]
            (let [vals (set (keep f anchors))]
              (cond
                (empty? vals) acc
                (= 1 (count vals)) (assoc acc k (first vals))
                :else (update acc :identity/conflict (fnil conj #{}) k))))
          {}
          [[:operation :operation]
           [:revision :revision]
           [:request :request]]))

(def ^:private anchor-keys [:operation :revision :request])

(defn- matches-anchor? [identity anchor]
  (every? (fn [[k value]] (= value (get anchor k))) identity))

(defn identity-basis
  "The observed identity of a group of anchors, and whether it is a usable
   check witness.

   :attributed? requires one anchor with the operation, revision and any
   request present in the joined identity. Conflicting fields disqualify
   the join. A row that
   cannot be attributed is still returned -- it is the trace overview, which
   says what happened without claiming to witness a check. That distinction is
   the whole point: an unattributed trace must never satisfy a check."
  [anchors]
  (let [ident (group-identity anchors)
        conflict (:identity/conflict ident)
        identity (select-keys ident anchor-keys)]
    (cond-> identity
      conflict (assoc :identity/conflict conflict)
      :always (assoc :attributed? (boolean (and (nil? conflict)
                                                (some? (:operation identity))
                                                (some? (:revision identity))
                                                (some #(matches-anchor? identity %) anchors)))))))

(defn- spans-for
  "The spans of `trace` that are SELF-CONSISTENTLY attributed to run `run` and
   test `test-id`: the run, the case and the identity all come from one span.
   A span belonging to another run, or to another case, is excluded here -- not
   after the fact -- so a row's run can never come from one span and its
   identity from another."
  [trace run test-id]
  (filterv (fn [s] (let [c (span-correlation s)]
                     (and (= run (:run c)) (= test-id (:test-id c)))))
           (:trace/spans trace)))

(defn trace-joins
  "[join] of `traces` (promote.trace Trace values) for run `run` and
   `test-ids`: one row per (trace, test id) whose spans each carry, ON THE SAME
   SPAN, hive.run.id = run, test.id = that id, and (with `:operation`) the
   operation being proved.

   Every identity field on a row is read off the spans that already passed
   that selection -- never from a wider span set, and never from a caller's
   expectation -- so a tuple can not be synthesized out of spans belonging to
   different requests or runs.

   `:operation` narrows the selection to spans carrying that operation, so an
   operation identity is PROVEN by the spans that carry it. A row whose spans
   then disagree on revision or request is not a witness: `:join/attributed?`
   is false and the conflict is named under `:join/conflict`. Such a row is
   still listed with its errors, so an overview of what happened survives; a
   reader that needs a witness requires `:join/attributed?`."
  [traces {:keys [run test-ids operation]}]
  (let [wanted (set test-ids)
        op (observed-value operation)]
    (vec
     (for [t traces
           test-id (sort wanted)
           :let [own (spans-for t run test-id)
                 own (if operation
                       (filterv #(= op (:operation (span-correlation %))) own)
                       own)]
           :when (seq own)]
       (let [ident (identity-basis (map span-correlation own))
             identity (select-keys ident anchor-keys)
             witnesses (when (:attributed? ident)
                         (filter #(matches-anchor? identity (span-correlation %)) own))
             tokens (set (map #(get (span-owned-attrs %) "hive.request.id") witnesses))
             request-token (when (= 1 (count tokens)) (first tokens))
             row {:join/source :trace
                  :join/run (str run)
                  :join/test-id test-id
                  :join/trace-id (:trace/id t)
                  :join/operation (:operation ident)
                  :join/revision (:revision ident)
                  :join/attributed? (boolean (:attributed? ident))
                  :join/spans (count own)
                  :join/errors (count (filter #(= :error (:span/status %)) own))}
             row (if (some? (:request ident))
                   (assoc row :join/request (:request ident))
                   row)]
         (cond-> row
          (:identity/conflict ident) (assoc :join/conflict (:identity/conflict ident))
          (:attributed? ident)
          (assoc :join/witness-errors (count (filter #(= :error (:span/status %)) witnesses)))
          (string? request-token) (assoc :join/request-token request-token)))))))

(def ^:private run-fields #{"hive.run.id" "run.id" "run"})
(def ^:private case-fields #{"test.id" "case.id" "case"})
(def ^:private identity-fields
  {"hive.operation" :operation
   "hive.artifact.revision" :revision
   "hive.request.id" :request})

(def ^:private log-tokens #"(?:[^\s,\"]+|\"(?:\\.|[^\"\\])*\")+|\"")

(defn- log-value [raw]
  (cond
    (re-matches #"\"(?:\\.|[^\"\\])*\"" raw)
    (try (json/read-str raw) (catch Exception _ nil))

    (str/includes? raw "\"") nil
    :else raw))

(defn- log-token [token]
  (let [[field raw] (str/split token #"=" 2)]
    (if (and raw (not (str/starts-with? token "\"")))
      {:field field :value (log-value raw)}
      {:value (log-value token)})))

(defn- agreed-log-value [tokens]
  (let [values (set (map :value tokens))
        value (first values)]
    (when (and (= 1 (count values)) (not (str/blank? value))) value)))

(defn- legacy-case [tokens]
  (let [run-marker? #(contains? run-fields (:field %))
        tail (drop-while (complement run-marker?) tokens)
        candidate (first (drop-while run-marker? tail))]
    (when-not (:field candidate) (:value candidate))))

(defn- log-line [line]
  (let [raw (re-seq log-tokens line)]
    (when-not (some #{"\""} raw)
      (let [tokens (mapv log-token raw)
            runs (filter #(contains? run-fields (:field %)) tokens)
            cases (filter #(contains? case-fields (:field %)) tokens)
            run (agreed-log-value runs)
            test-id (if (seq cases) (agreed-log-value cases) (legacy-case tokens))
            by-field (group-by :field tokens)]
        (when (and run (not (str/blank? test-id)))
          {:run run :test-id test-id :text line
           :request-token (agreed-log-value (get by-field "hive.request.id"))
           :identity (into {}
                           (keep (fn [[field key]]
                                   (when-let [entries (get by-field field)]
                                     [key (some-> (agreed-log-value entries)
                                                  observed-value)])))
                           identity-fields)})))))

(defn log-joins
  "Join log lines by their exact run and case. A case is a test.id, case.id or
   case field, or a bare token immediately after a run field in legacy logs.
   Quoted values use JSON string escapes. Conflicting scope fields disqualify
   a line. The first selected line supplies the operation, revision and any
   request. Conflicting identity fields leave that line unattributed."
  [logs {:keys [run test-ids window slack-ms max-lines]
         :or {max-lines 20}}]
  (let [wanted (sort (set (map str test-ids)))]
    (vec (for [[svc text] (sort-by key logs)
               :let [lines (if window
                             (why/log-window text window (or slack-ms why/default-slack-ms))
                             (str/split-lines (str text)))
                     by-case (when run
                               (->> lines (keep log-line)
                                    (filter #(= (str run) (:run %)))
                                    (group-by :test-id)))]
               test-id wanted
               :let [matched (get by-case test-id)
                     anchor (first matched)
                     ident (:identity anchor)]
               :when anchor]
           (cond-> {:join/source :log
                    :join/run (:run anchor)
                    :join/test-id (:test-id anchor)
                    :join/service svc
                    :join/operation (:operation ident)
                    :join/revision (:revision ident)
                    :join/attributed? (and (some? (:operation ident))
                                           (some? (:revision ident))
                                           (not-any? nil? (vals ident)))
                    :join/lines (count matched)
                    :join/excerpt (mapv :text (take max-lines matched))}
             (:request ident) (assoc :join/request (:request ident))
             (:request-token anchor) (assoc :join/request-token (:request-token anchor)))))))

;; ---------------------------------------------------------------- readbacks

(defn readback-identity
  "The identity an independent readback OBSERVED: {:operation :revision
   :request}, each nil when nobody observed it. Precedence, strongest first:

     1. `observed-identity`   what the target's reader reported beside the row
     2. `observed`            a row carrying its own :operation/:revision

   Nothing is ever read off `expected`: an expectation that stamped the
   observation would make the check agree with itself."
  [{:keys [observed observed-identity]}]
  (let [from-row (when (map? observed) (select-keys observed [:operation :revision :request]))
        id (merge (select-keys (or observed-identity {}) [:operation :revision :request])
                  from-row)]
    {:operation (:operation id)
     :revision (:revision id)
     :request (:request id)}))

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
   the identity it answers for. `:readback/run` and `:readback/test-id` are
   recorded as given and are never inferred from the observation, which would
   let the evidence name its own case. `:readback/operation`,
   `:readback/revision` and `:readback/request` come from
   `readback-identity` -- the OBSERVER's own report -- never from `expected`."
  [{:keys [id expected observed sensor source run test-id] :as row}]
  (let [s (classify sensor)
        ident (readback-identity row)]
    (cond-> (merge {:readback/id id
                    :readback/source (or source :api)
                    :readback/run run
                    :readback/test-id test-id
                    :readback/expected expected
                    :readback/observed observed
                    :readback/sensor-status (:sensor/status s)}
                   ;; NAMESPACED on the row: a bare :operation/:revision would
                   ;; collide with the portable :evidence/* spellings and be
                   ;; invisible to every reader that looks for the row's own.
                   (reduce-kv (fn [m k v]
                                (if (some? v) (assoc m (keyword "readback" (name k)) v) m))
                              {} ident))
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

;; ------------------------------------------- portable evidence boundary

(defn- join->observation
  "One join as a portable observation, or nil when it is not a WITNESS.

   This is the fail-closed edge. `hive-test.evidence/read-run` maps
   `:join/operation` and `:join/revision` onto the portable facts but knows
   nothing about `:join/attributed?`, so handing it a row it cannot judge
   would let an unattributed trace -- or a mixed-span conflict -- satisfy a
   check. Such a row is dropped here rather than translated, and is reported
   under `:unattributed` by `->evidence-run` so nothing is silently lost."
  [join run]
  (when (true? (:join/attributed? join))
    (cond-> {:evidence/run (str (or (:join/run join) run))
             :evidence/check-id (:join/test-id join)
             :evidence/operation (:join/operation join)
             :evidence/revision (:join/revision join)
             :evidence/source :harness
             :evidence/observed (if (pos? (or (get join :join/witness-errors (:join/errors join)) 0))
                                  :error :ok)
             :evidence/reported-by :fixture/join
             :evidence/trace-id (:join/trace-id join)
             :evidence/service (:join/service join)
             :evidence/lines (:join/lines join)
             :evidence/spans (:join/spans join)}
      (some? (:join/request join)) (assoc :evidence/request (:join/request join)))))

(defn- readback->observation
  "One readback as a portable observation. Its `:readback/agree?` IS the
   observation; its identity is the OBSERVER's, which `read-run` would
   otherwise drop, so it is carried explicitly here."
  [rb run]
  (when (contains? rb :readback/agree?)
    (cond-> {:evidence/run (str (or (:readback/run rb) run))
             :evidence/check-id (:readback/id rb)
             :evidence/source (or (:readback/source rb) :api)
             :evidence/observed (if (:readback/agree? rb) :ok :fail)
             :evidence/reported-by :fixture/readback}
      (some? (:readback/operation rb)) (assoc :evidence/operation (:readback/operation rb))
      (some? (:readback/revision rb)) (assoc :evidence/revision (:readback/revision rb))
      (some? (:readback/request rb)) (assoc :evidence/request (:readback/request rb)))))

(defn ->evidence-run
  "`observation` translated into the portable run shape
   `hive-test.evidence/read-run` (and `diagnose`) reads.

   This is the integration boundary, kept on the PRODUCER side so the receiver
   stays untouched: the compose adapter owns its own vocabulary and does the
   translation itself, which is the established adapter style. A caller that
   feeds raw `read-run` directly bypasses every rule below, so Callers of raw
   read-run MUST use this translator for Compose evidence.

   Three things `read-run` cannot do are done here, deliberately:

   - `:fixture/run` is stamped, because an Observation names its fixture but
     not the run id the checks are judged against.
   - the CASE id a join carries is mapped to the CHECK id the receiver matches
     on, through `:case->check`, and ONLY through it. `read-run` copies
     `:join/test-id` straight onto `:evidence/check-id`, which would let a case
     id that happens to equal a check id satisfy a check BY ACCIDENT. So a join
     with no explicit binding is never emitted as evidence at all: it is
     carried under `:unmapped`, an overview record that names its case and
     witnesses nothing. A case id is never assumed to be a check id.
   - every join and readback is filtered through its `attributed?` / `agree?`
     flag. `read-run` maps join identity but not that flag, so an unattributed
     trace would otherwise witness a check. Unattributed joins are NOT dropped
     silently: they are listed under `:unattributed` for the overview.

   Readbacks are independent: each carries its own actual `:readback/id`, which
   IS a check id by construction, so they need no mapping and are passed
   through unchanged.

   Sensors and readiness pass through unchanged: `read-run` already folds the
   producer's three-valued vocabulary (`:available` `:unavailable`
   `:dependency-failed`) onto the portable one."
  ([observation run] (->evidence-run observation run {}))
  ([observation run {:keys [case->check]}]
   (let [case->check (or case->check {})
         joins (:fixture/joins observation)
         ;; A join becomes evidence only when the caller EXPLICITLY bound its
         ;; case to a check. No fallback: `(get m k k)` here would emit an
         ;; unmapped case id as a check id, and a case/check id collision would
         ;; then satisfy a check nobody mapped.
         bound (fn [j] (when (true? (:join/attributed? j))
                         (when-let [check (get case->check (:join/test-id j))]
                           (some-> (join->observation j run)
                                   (assoc :evidence/check-id check)))))
         obs   (vec (keep bound joins))
         unmapped (vec (for [j joins
                             :when (and (true? (:join/attributed? j))
                                        (not (contains? case->check (:join/test-id j))))]
                         (select-keys j [:join/source :join/run :join/test-id
                                         :join/trace-id :join/service
                                         :join/operation :join/revision
                                         :join/request :join/lines :join/spans
                                         :join/errors])))
         reads (vec (keep #(readback->observation % run) (:fixture/readbacks observation)))
         all   (vec (concat obs reads))]
     {:fixture/run run
      :fixture/sensors (or (:fixture/sensors observation) {})
      :fixture/readiness (:fixture/readiness observation)
      ;; The id names the FULL run identity plus a position, so two runs'
      ;; evidence never reads alike.
      :evidence (vec (map-indexed
                      (fn [i ev] (assoc ev :evidence/id (str run "-" i)))
                      all))
      :unattributed (vec (remove #(true? (:join/attributed? %)) joins))
      :unmapped unmapped})))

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
  [plan {:keys [health probes traces logs run test-ids window operation readback-rows
                active self project now]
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
                     :fixture/joins (vec (concat (when traces
                                                   (trace-joins traces {:run run :test-ids test-ids
                                                                        :operation operation}))
                                                 (when logs
                                                   (log-joins logs {:run run :test-ids test-ids
                                                                    :window window}))))
                     :fixture/readbacks (readbacks (or readback-rows []) {:run run})
                     :fixture/refusals (vec (or refus []))}
              (r/err? id) (assoc :fixture/plan-problems (plan-problems plan)))]
    (merge obs (verdict obs (:fixture/required-sensors plan)))))
