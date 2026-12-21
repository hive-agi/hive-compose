(ns hive-compose.boundary.files-test
  "The EDN reads of `hive-compose.boundary.files` (profiles, state, lock) and
   how they differ from `hive-di.file/read-edn`, which they delegate to: the
   absent value, the error category and a file that holds `nil`."
  (:require [clojure.test :refer [deftest is testing]]
            [hive-compose.boundary.files :as files]
            [hive-di.file :as di-file]
            [hive-dsl.result :as r])
  (:import (java.nio.file Files)
           (java.nio.file.attribute FileAttribute)))

;; SPDX-License-Identifier: MIT

(defn- temp-dir []
  (str (Files/createTempDirectory "hive-compose-files" (make-array FileAttribute 0))))

(defn- file-with [content]
  (let [path (str (temp-dir) "/f.edn")]
    (spit path content)
    path))

(defn- missing-path [] (str (temp-dir) "/absent.edn"))

(deftest missing-file-yields-the-callers-absent-value
  ;; hive-di answers (ok nil) for every caller; each caller keeps its own absent
  (let [path (missing-path)]
    (testing "profiles and lock are nil when there is no file"
      (is (= (r/ok nil) (files/read-profiles path)))
      (is (= (r/ok nil) (files/read-lock path))))
    (testing "state is the empty map when there is no file"
      (is (= (r/ok {}) (files/load-state path))))))

(deftest a-file-holding-nil-is-not-absent
  ;; hive-di cannot tell a missing file from a file reading as nil; the local
  ;; read could, and load-state must keep answering nil, not {}
  (let [path (file-with "nil")]
    (is (= (r/ok nil) (files/load-state path)))
    (is (= (r/ok nil) (files/read-profiles path)))))

(deftest malformed-edn-carries-the-callers-category
  ;; hive-di answers :io/edn-read; each caller reports its own category
  (let [path (file-with "{:active")]
    (doseq [[f category] [[files/read-profiles :compose/profiles-unreadable]
                          [files/load-state :compose/state-unreadable]
                          [files/read-lock :compose/lock-unreadable]]]
      (let [res (f path)]
        (is (r/err? res))
        (is (= category (:error res)))
        (is (string? (:message res)) "the message of the parse failure is kept")
        (is (string? (:class res)) "and the exception class")))))

(deftest unreadable-path-carries-the-callers-category
  ;; a directory exists but cannot be slurped
  (let [res (files/load-state (temp-dir))]
    (is (r/err? res))
    (is (= :compose/state-unreadable (:error res)))))

(deftest readers-are-the-default-edn-readers
  (testing "built-in tags read"
    (let [res (files/read-profiles (file-with "{:at #inst \"2026-12-06T00:00:00Z\" :id #uuid \"00000000-0000-0000-0000-000000000001\"}"))]
      (is (r/ok? res))
      (is (inst? (get-in res [:ok :at])))
      (is (uuid? (get-in res [:ok :id])))))
  (testing "an unknown tag is an unreadable file, not data"
    (let [res (files/read-profiles (file-with "{:x #foo/bar 1}"))]
      (is (r/err? res))
      (is (= :compose/profiles-unreadable (:error res)))))
  (testing "code is never evaluated"
    (is (r/err? (files/read-profiles (file-with "#=(+ 1 2)"))))))

(deftest the-read-is-delegated-to-hive-di
  (let [seen (atom [])]
    (with-redefs [di-file/read-edn (fn [path] (swap! seen conj path) (r/ok {:from :di}))]
      (let [path (file-with "{:from :local}")]
        (is (= (r/ok {:from :di}) (files/read-profiles path)))
        (is (= (r/ok {:from :di}) (files/load-state path)))
        (is (= (r/ok {:from :di}) (files/read-lock path)))
        (is (= 3 (count @seen)))))
    (testing "a missing file is answered without reading"
      (reset! seen [])
      (with-redefs [di-file/read-edn (fn [path] (swap! seen conj path) (r/ok :unexpected))]
        (is (= (r/ok {}) (files/load-state (missing-path))))
        (is (empty? @seen))))))
