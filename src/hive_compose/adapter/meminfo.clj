(ns hive-compose.adapter.meminfo
  "IHostMemory over Linux /proc/meminfo (hc-16a). The parse is pure
   (`hive-compose.promote.resources/parse-meminfo`); this is only the read."
  (:require [clojure.string :as str]
            [hive-compose.port :as port]
            [hive-compose.promote.resources :as res]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(defn- read-lines
  "The text of `f`, read line by line (procfs answers EINVAL to `available`)."
  [f]
  (with-open [rd (java.io.BufferedReader. (java.io.FileReader. (str f)))]
    (str/join "\n" (doall (line-seq rd)))))

(defrecord ProcMeminfo [path]
  port/IHostMemory
  (-mem-available [_]
    (r/let-ok [text (r/try-effect* :compose/meminfo-unreadable (read-lines path))]
      (if-let [b (res/parse-meminfo text)]
        (r/ok b)
        (r/err :compose/meminfo-unreadable {:path path :hint "no MemAvailable line"})))))

(defn parse-pressure
  "{:swap-free :swap-total :load1 :cpus} of /proc/meminfo `meminfo`, the
   first field of /proc/loadavg `loadavg` and `cpus`; a key whose line is
   absent is left out. Pure."
  [meminfo loadavg cpus]
  (let [kb (fn [k] (some->> (re-find (re-pattern (str "(?m)^" k ":\\s+(\\d+)\\s*kB")) (str meminfo))
                            second parse-long (* 1024)))
        load1 (some-> (re-find #"^\s*([0-9.]+)" (str loadavg)) second parse-double)]
    (cond-> {}
      (kb "SwapFree") (assoc :swap-free (kb "SwapFree"))
      (kb "SwapTotal") (assoc :swap-total (kb "SwapTotal"))
      load1 (assoc :load1 load1)
      (pos? (or cpus 0)) (assoc :cpus cpus))))

(extend-type ProcMeminfo
  port/IHostPressure
  ;; friction 20261123131731-0efefcbd: admission reads swap and load too
  (-pressure [{:keys [path]}]
    (r/try-effect* :compose/meminfo-unreadable
      (parse-pressure (read-lines path)
                      (try (read-lines "/proc/loadavg") (catch Exception _unreadable ""))
                      (.availableProcessors (Runtime/getRuntime))))))

(defn make-host-memory
  "IHostMemory reading `path` (default /proc/meminfo)."
  ([] (make-host-memory "/proc/meminfo"))
  ([path] (->ProcMeminfo path)))
