(ns hive-compose.adapter.tempo-provenance-test
  "Verify fixture attribution across an isolated OTLP collector and Tempo."
  (:require [clojure.data.json :as json]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [hive-compose.adapter.tempo :as tempo]
            [hive-compose.port :as port]
            [hive-compose.promote.fixture-evidence :as fixture]
            [hive-compose.promote.otel :as otel]
            [hive-dsl.result :as r]
            [hive-test.evidence :as evidence])
  (:import [java.net URI]
           [java.net.http HttpClient HttpRequest HttpRequest$BodyPublishers
            HttpResponse$BodyHandlers]
           [java.time Duration]))

;; SPDX-License-Identifier: MIT

(defn- docker! [& args]
  (let [{:keys [exit out err]} (apply shell/sh "docker" args)]
    (if (zero? exit)
      (str/trim out)
      (throw (ex-info "Docker fixture command failed" {:operation (first args) :exit exit :error err})))))

(defn- port-url [container port]
  (let [binding (docker! "port" container (str port "/tcp"))
        [_ local] (re-matches #"127\.0\.0\.1:(\d+)" binding)]
    (when (or (nil? local) (= "7910" local))
      (throw (ex-info "Expected a private loopback port" {:binding binding})))
    (str "http://" binding)))

(defn- with-collector [f]
  (let [name (str "hive-compose-trace-provenance-" (random-uuid))
        {:keys [ports image]} (get otel/provider "otel")
        network (docker! "network" "create" name)]
    (try
      (let [container (docker! "run" "--detach" "--rm" "--pull" "never" "--name" name
                               "--network" network "--publish" (str "127.0.0.1::" (:tempo ports))
                               "--publish" (str "127.0.0.1::" (:otlp-http ports))
                               "--env" "GF_ANALYTICS_REPORTING_ENABLED=false"
                               "--env" "GF_ANALYTICS_CHECK_FOR_UPDATES=false"
                               "--env" "GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES=false"
                               image)]
        (try
          (f {:container container
              :tempo (port-url container (:tempo ports))
              :ingest (port-url container (:otlp-http ports))})
          (finally (docker! "rm" "-f" "-v" container))))
      (finally (docker! "network" "rm" network)))))

(defn- await-result [description probe]
  (let [deadline (+ (System/nanoTime) 45000000000)]
    (loop []
      (if-let [result (probe)]
        result
        (if (< (System/nanoTime) deadline)
          (do (Thread/sleep 200) (recur))
          (throw (ex-info "Timed out waiting for the collector fixture" {:waiting-for description})))))))

(defn- encode-attributes [m]
  (mapv (fn [[k v]] {"key" k "value" {"stringValue" v}}) m))

(defn- post-spans! [url trace-id resource attributes]
  (let [nanos (* 1000000 (System/currentTimeMillis))
        spans (mapv (fn [i attrs]
                      {"traceId" trace-id "spanId" (format "%016x" (inc i))
                       "name" "fixture PUT" "kind" 2 "status" {"code" 1}
                       "startTimeUnixNano" (str nanos) "endTimeUnixNano" (str (+ nanos 1000000))
                       "attributes" (encode-attributes attrs)})
                    (range) attributes)
        body (json/write-str
              {"resourceSpans" [{"resource" {"attributes" (encode-attributes resource)}
                                 "scopeSpans" [{"scope" {"name" "compose.provenance"}
                                                "spans" spans}]}]})
        request (-> (HttpRequest/newBuilder (URI/create (str url "/v1/traces")))
                    (.timeout (Duration/ofSeconds 4))
                    (.header "Content-Type" "application/json")
                    (.POST (HttpRequest$BodyPublishers/ofString body))
                    (.build))
        response (.send (HttpClient/newHttpClient) request (HttpResponse$BodyHandlers/ofString))]
    (when-not (and (= 200 (.statusCode response))
                   (zero? (let [raw (get-in (json/read-str (.body response))
                                           ["partialSuccess" "rejectedSpans"] "0")]
                            (parse-long (str raw)))))
      (throw (ex-info "Collector refused fixture spans" {:status (.statusCode response)
                                                        :body (.body response)})))))

(defn- ingest-and-fetch [query ingest resource attributes]
  (let [trace-id (str/replace (str (random-uuid)) "-" "")]
    (post-spans! ingest trace-id resource attributes)
    (await-result trace-id
           (fn []
             (let [trace (:ok (port/-trace query trace-id))]
               (when (= (count attributes) (count (:trace/spans trace))) trace))))))

(deftest ^:integration tempo-retains-the-boundary-between-resource-and-span-evidence
  (with-collector
    (fn [{:keys [container tempo ingest]}]
      (let [query (tempo/make-query {:base-url tempo :connect-timeout-ms 1000
                                    :request-timeout-ms 1500})
            run (str (random-uuid))
            attrs {"hive.run.id" run "test.id" "case-one" "hive.operation" "op/put"
                   "hive.artifact.revision" "revision-a" "hive.request.id" "request-1"}
            resource {"service.name" "reference-fixture"}
            check {:check/id :check/request :check/operation :op/put
                   :check/revision "revision-a" :check/request "request-1"
                   :check/layer :infrastructure :check/want :present}]
        (await-result :ready
               #(and (r/ok? (port/-health query))
                     (zero? (:exit (shell/sh "docker" "exec" container "curl" "-fsS"
                                            "http://127.0.0.1:13133/ready")))))
        (doseq [[name resource spans expected]
                [[:complete resource [attrs] :passed]
                 [:resource-request (assoc resource "hive.request.id" "request-1")
                  [(dissoc attrs "hive.request.id")] :incomplete]
                 [:split resource [(dissoc attrs "hive.request.id")
                                   (dissoc attrs "hive.artifact.revision")] :incomplete]]]
          (testing (str name)
            (let [trace (ingest-and-fetch query ingest resource spans)
                  rows (fixture/trace-joins [trace] {:run run :test-ids ["case-one"]})
                  translated (fixture/->evidence-run {:fixture/joins rows} run
                                                    {:case->check {"case-one" :check/request}})
                  report (evidence/diagnose run [check] translated)]
              (is (= (count spans) (count (:trace/spans trace))))
              (is (= expected (:report/status report)) (pr-str report))
              (case name
                :complete (is (= "request-1" (:join/request (first rows))))
                :resource-request
                (let [span (first (:trace/spans trace))]
                  (is (= "request-1" (get-in span [:span/attrs "hive.request.id"])))
                  (is (nil? (get-in span [:span/own-attrs "hive.request.id"]))))
                :split (is (false? (:join/attributed? (first rows))))))))))))
