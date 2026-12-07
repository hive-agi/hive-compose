(ns hive-compose.targets-contract-test
  "The published TargetsResult against the rows ops/targets REALLY answers,
   serialized the way the API sends them (card 20261128011245-03d4c38e).

   The runtime row carries :generated (every declared generated path that is
   missing) and, when a project preflight finds one, :problem; the spec used to
   publish neither, so a client reading it could not know they exist. These
   fixtures are taken from the live pipeline over the passive two-project
   fixture in `scoped-targets-test` (dc-inventory healthy, fun-flores gone) and
   validated with the same networknt 2020-12 stack `openapi-contract-test`
   validates requests with: a shape the runtime answers is proven to be what
   the spec publishes, and the healthy and unscoped answers are proven
   unchanged."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [hive-compose.pipeline.ops :as ops]
            [hive-compose.stub :as stub])
  (:import (com.networknt.schema InputFormat SchemaRegistry SpecificationVersion)
           (tools.jackson.dataformat.yaml YAMLMapper)))

;; SPDX-License-Identifier: MIT

(def spec
  (delay (json/read-str (str (.readTree (YAMLMapper.) ^String (slurp (io/resource "hive_compose/openapi.yaml")))))))

(def ^:private registry (delay (SchemaRegistry/withDefaultDialect SpecificationVersion/DRAFT_2020_12)))

(defn- response-problems
  "Validation messages of answer `value` (as the API sends it, JSON) against
   response schema `schema-name` - the same harness openapi-contract-test uses."
  [schema-name value]
  (let [doc {"$schema" "https://json-schema.org/draft/2020-12/schema"
             "$ref" (str "#/components/schemas/" schema-name)
             "components" (get @spec "components")}
        s (.getSchema ^SchemaRegistry @registry ^String (json/write-str doc) InputFormat/JSON)]
    (mapv str (.validate s ^String (json/write-str value) InputFormat/JSON))))

(defn- wire
  "`x` as the API sends it: encoded with clojure.data.json and read back, so
   every keyword value is spelled exactly as it reaches a client (a namespaced
   reason loses its namespace; kebab keys stay kebab)."
  [x]
  (json/read-str (json/write-str x :escape-slash false)))

;; ---------------------------------------------------------------------------
;; the passive two-project fixture, shared with scoped-targets-test

(def present
  #{"/w/dc-inventory"
    "/w/dc-inventory/compose.yaml"
    "/w/dc-inventory/.recortes/seed.json"
    "/w/healthy"
    "/w/healthy/compose.yaml"})

(defn- exists? [p] (if (contains? present p) :present :missing))

(def inventory
  "A healthy project whose `.recortes/cache` is generated and NOT there."
  {:project/id "dc-inventory"
   :project/dir "/w/dc-inventory"
   :project/files ["compose.yaml"]
   :project/generated [{:generated/path ".recortes/seed.json"
                        :generated/generator "bb recortes:seed"}
                       {:generated/path ".recortes/cache"
                        :generated/generator "bb recortes:cache"
                        :generated/manifest "bb.edn"}]})

(def flores
  "The unrelated project somebody else registered: its checkout is gone."
  {:project/id "fun-flores"
   :project/dir "/w/fun-flores"
   :project/files ["compose.yaml"]
   :project/generated [{:generated/path ".recortes"
                        :generated/generator "bb recortes:all"
                        :generated/manifest "bb.edn"}]})

(def healthy
  "A project with nothing generated declared: the row that must stay identical."
  {:project/id "healthy"
   :project/dir "/w/healthy"
   :project/files ["compose.yaml"]})

(def settings
  {:compose/default-ttl-minutes 60
   :compose/default-idle-action :stop
   :compose/profiles {}
   :compose/projects {"dc-inventory" inventory
                      "fun-flores" flores
                      "healthy" healthy}})

(defn- ctx [projects]
  (let [clock (atom 0)]
    {:engine (stub/engine {} {}
                          {"dc-inventory" {"postgres" {} "api" {:deps ["postgres"]}}
                           "fun-flores" {"flores-web" {}}
                           "healthy" {"app" {}}})
     :settings (assoc settings :compose/projects projects)
     :state (atom {:active {} :current nil})
     :now #(deref clock)
     :clock clock
     :exists? exists?}))

;; ---------------------------------------------------------------------------

(deftest a-healthy-targets-answer-still-validates
  (testing "the row a project with nothing generated declares is unchanged: no
            generated problem, no problem key at all"
    (let [res (ops/targets (ctx {"healthy" healthy}) "healthy")
          row (first (:ok res))
          sent (wire (:ok res))]
      (is (= [] (:generated row)))
      (is (not (contains? row :problem)) "nothing to preflight, no problem key")
      (is (= [{"project" "healthy" "always-on" ["app"] "profiles" []
               "generated" []}]
             sent))
      (is (= [] (response-problems "TargetsResult" sent))))))

(deftest an-unscoped-targets-answer-validates-and-keeps-every-row
  (testing "the global listing keeps both projects, in order, with generated
            present on every row"
    (let [res (ops/targets (ctx {"dc-inventory" inventory "healthy" healthy}))
          sent (wire (:ok res))]
      (is (= ["dc-inventory" "healthy"] (mapv #(get % "project") sent)))
      (is (every? #(contains? % "generated") sent) "generated is always present")
      (is (= [] (response-problems "TargetsResult" sent))))))

(deftest a-missing-generated-targets-answer-publishes-what-it-reports
  (testing "the row that reports a generated path conforms to the published
            TargetsResult, generated problem and project problem included"
    (let [res (ops/targets (ctx {"dc-inventory" inventory "fun-flores" flores}))
          by-project (into {} (map (juxt :project identity)) (:ok res))
          sent (wire (:ok res))
          sent-by (into {} (map (juxt #(get % "project") identity)) sent)]
      (testing "the runtime row carries both, as the pipeline builds it"
        (is (= [{:reason :compose/generated-missing
                 :project "dc-inventory"
                 :path "/w/dc-inventory/.recortes/cache"
                 :generator "bb recortes:cache"
                 :manifest "/w/dc-inventory/bb.edn"}]
               (:generated (by-project "dc-inventory"))))
        (is (= {:reason :compose/project-missing :project "fun-flores"
                :missing :dir :paths ["/w/fun-flores"]}
               (:problem (by-project "fun-flores"))))
        (is (= [{:reason :compose/generated-missing
                 :project "fun-flores"
                 :path "/w/fun-flores/.recortes"
                 :generator "bb recortes:all"
                 :manifest "/w/fun-flores/bb.edn"}]
               (:generated (by-project "fun-flores")))
            "the dead checkout's own generated path is reported too, beside
             the missing dir"))
      (testing "and the published contract validates it, on the wire spelling"
        (is (= [] (response-problems "TargetsResult" sent)))
        (testing "the reason is the unqualified name a client receives"
          (is (= "generated-missing"
                 (get-in sent-by ["dc-inventory" "generated" 0 "reason"])
                 (get-in sent-by ["fun-flores" "generated" 0 "reason"])))
          (is (= "project-missing" (get-in sent-by ["fun-flores" "problem" "reason"])))
          (is (= "dir" (get-in sent-by ["fun-flores" "problem" "missing"]))))))))

(deftest an-unreadable-project-publishes-its-own-shape
  (testing "project-unreadable is the other variant the preflight can answer:
            same shared keys, :unreadable instead of :missing"
    (let [unreadable? (fn [p] (if (= "/w/dc-inventory" p) :unknown (exists? p)))
          c (assoc (ctx {"dc-inventory" inventory}) :exists? unreadable?)
          row (first (:ok (ops/targets c "dc-inventory")))
          sent (wire (:ok (ops/targets c "dc-inventory")))]
      (is (= :compose/project-unreadable (:reason (:problem row))))
      (is (= :dir (:unreadable (:problem row))))
      (is (= ["/w/dc-inventory"] (:paths (:problem row))))
      (is (= [] (response-problems "TargetsResult" sent)))
      (is (= "project-unreadable" (get-in sent [0 "problem" "reason"]))
          "a client sees the unqualified reason")
      (is (= "dir" (get-in sent [0 "problem" "unreadable"]))))))

(deftest a-generated-problem-needs-no-generator-or-manifest
  (testing "a declared path with nothing said about its generator is still a
            valid generated problem: neither key is invented"
    (let [bare (assoc inventory :project/generated [{:generated/path ".recortes"}])
          sent (wire (:ok (ops/targets (ctx {"dc-inventory" bare}) "dc-inventory")))
          row (first (:ok (ops/targets (ctx {"dc-inventory" bare}) "dc-inventory")))]
      (is (= [{:reason :compose/generated-missing
               :project "dc-inventory"
               :path "/w/dc-inventory/.recortes"}]
             (:generated row)))
      (is (= [] (response-problems "TargetsResult" sent))))))

(deftest the-three-required-keys-are-all-the-spec-demands
  (testing "the extension is additive: required is still exactly project,
            always-on, profiles, so a reader written before it keeps working"
    (let [item-schema (get-in @spec ["components" "schemas" "TargetsResult" "items"])
          item (get item-schema "properties")
          required (get item-schema "required")]
      (is (= ["project" "always-on" "profiles"] required))
      (is (contains? item "generated") "generated is published")
      (is (contains? item "problem") "problem is published")
      (testing "and the item is open, as it always was: extra keys are not refused"
        (is (not (contains? item-schema "additionalProperties")))
        (is (= [] (response-problems "TargetsResult"
                                     [{"project" "p" "always-on" [] "profiles" []
                                       "a-key-from-the-future" 1}])))))))
