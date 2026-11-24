(ns hive-compose.promote.report-test
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [clojure.test.check.clojure-test :refer [defspec]]
            [clojure.test.check.generators :as gen]
            [clojure.test.check.properties :as prop]
            [hive-compose.boundary.report :as br]
            [hive-compose.promote.report :as report]
            [hive-dsl.result :as r]))

;; SPDX-License-Identifier: MIT

(defn- fixture [f] (slurp (io/resource (str "reports/" f))))

(defn- parsed [f]
  (let [res (br/parse (fixture f))]
    (is (r/ok? res) (pr-str res))
    (:ok res)))

(defn- by-status [rep]
  (into {} (map (juxt :case/id :case/status)) (:report/cases rep)))

;; ---------------------------------------------------------------------------
;; JUnit fixtures
;; ---------------------------------------------------------------------------

(deftest surefire
  (let [rep (parsed "surefire.xml")]
    (is (report/valid-report? rep))
    (is (= :junit (:report/format rep)))
    (is (= {:passed 1 :failed 1 :error 1 :skipped 1} (:report/totals rep)))
    (is (= {"com.example.CalcTest/com.example.CalcTest.adds" :passed
            "com.example.CalcTest/com.example.CalcTest.subtracts" :failed
            "com.example.CalcTest/com.example.CalcTest.divides" :error
            "com.example.CalcTest/com.example.CalcTest.multiplies" :skipped}
           (by-status rep)))
    (let [sub (second (:report/cases rep))]
      (is (= 0.012 (:case/time-s sub)))
      (is (str/starts-with? (:case/message sub) "expected: <3> but was: <4>"))
      (is (str/includes? (:case/message sub) "CalcTest.java:18") "the CDATA body is kept")
      (is (= "computing 7 - 4" (:case/output sub))))))

(deftest jest-junit
  (let [rep (parsed "jest-junit.xml")]
    (is (= {"sum/sum adds 1 + 2 to equal 3" :passed
            "sum/sum adds negatives" :failed
            "sum/sum handles bigint" :skipped}
           (by-status rep))
        "a classname repeating the name is not doubled into the id")
    (is (str/includes? (:case/message (second (:report/cases rep))) "Received: -1"))))

(deftest go-junit-report
  (let [rep (parsed "go-junit-report.xml")]
    (is (= {:passed 1 :failed 1 :error 1 :skipped 1} (:report/totals rep)))
    (is (= "example.com/shop/cart/example.com/shop/cart.TestTotal"
           (:case/id (first (report/failed-cases rep)))))
    (is (str/includes? (:case/message (last (:report/cases rep))) "index out of range"))))

(deftest pytest
  (let [rep (parsed "pytest.xml")
        [_ cancel refund ship] (:report/cases rep)]
    (is (= "pytest/tests.test_orders.test_cancel[paid]" (:case/id cancel)))
    (is (= "tests.test_orders" (:case/classname cancel)))
    (is (= "test_cancel[paid]" (:case/name cancel)))
    (is (str/starts-with? (:case/message cancel) "assert 'paid' == 'cancelled'\n"))
    (is (= "refunds not wired yet" (first (str/split-lines (:case/message refund)))))
    (is (= :error (:case/status ship)))
    (is (= "connecting..." (:case/output ship)) "system-err is output too")))

(deftest junit-tolerates-missing-attributes-and-nesting
  (let [xml "<testsuites>
               <testsuite name=\"outer\">
                 <testsuite name=\"inner\"><testcase name=\"a\" time=\"bogus\"/></testsuite>
                 <testsuite><testcase classname=\"K\" name=\"b\" time=\"1,234.5\"/></testsuite>
                 <testcase/>
               </testsuite>
               <testcase name=\"loose\"><failure/><skipped/></testcase>
             </testsuites>"
        rep (:ok (br/parse xml))]
    (is (report/valid-report? rep))
    ;; the nearest named suite, not the path of suites
    (is (= ["inner/a" "outer/K.b" "outer" "loose"] (mapv :case/id (:report/cases rep))))
    (is (= [nil nil nil nil] (mapv :case/time-s (:report/cases rep)))
        "a thousands separator is not guessed at: 1,234.5 reads as no time")
    (is (= :failed (:case/status (last (:report/cases rep)))) "a failure outranks a skip")
    (testing "a bare <testsuite> root"
      (is (= ["s/x"] (mapv :case/id (:report/cases (:ok (br/parse "<testsuite name='s'><testcase name='x'/></testsuite>")))))))))

(deftest junit-refuses-what-is-not-junit
  (is (= :junit/unknown-root (:reason (br/parse "<html><body/></html>"))))
  (is (= :xml/unparseable (:reason (br/parse "<testsuite><testcase></testsuite>"))))
  (is (= :report/malformed (:error (br/parse-junit nil)))))

(deftest xml-is-xxe-safe
  (testing "an external entity is never resolved"
    (let [res (br/parse "<?xml version=\"1.0\"?><!DOCTYPE t [<!ENTITY x SYSTEM \"file:///etc/passwd\">]><testsuite name=\"&x;\"/>")]
      (is (r/err? res))
      (is (= :report/malformed (:error res)))
      (is (not (str/includes? (pr-str res) "root:")))))
  (testing "nor is entity expansion (billion laughs)"
    (is (r/err? (br/parse (str "<?xml version=\"1.0\"?><!DOCTYPE l [<!ENTITY a \"aaaaaaaaaa\">"
                               "<!ENTITY b \"&a;&a;&a;&a;&a;&a;&a;&a;&a;&a;\">"
                               "<!ENTITY c \"&b;&b;&b;&b;&b;&b;&b;&b;&b;&b;\">]>"
                               "<testsuite name=\"&c;\"/>")))))
  (testing "nor an external DTD"
    (is (r/err? (br/parse "<!DOCTYPE testsuite SYSTEM \"http://127.0.0.1:1/x.dtd\"><testsuite/>")))))

;; ---------------------------------------------------------------------------
;; TAP fixtures
;; ---------------------------------------------------------------------------

(deftest node-test-tap
  (let [rep (parsed "node-test.tap")
        [adds subtracts kafka refunds] (:report/cases rep)]
    (is (report/valid-report? rep))
    (is (= :tap (:report/format rep)))
    (is (= {"math/adds" :passed "math/subtracts" :failed "needs kafka" :skipped "refunds" :skipped}
           (by-status rep))
        "subtests flatten into parent/child; a suite failing through its subtests is not a case")
    (is (= {:passed 1 :failed 1 :error 0 :skipped 2} (:report/totals rep)))
    (is (= 5.1E-4 (:case/time-s adds)) "duration_ms of the YAML block")
    (is (str/includes? (:case/message subtracts) "1 !== 2") "the YAML block is kept raw")
    (is (str/includes? (:case/message subtracts) "failureType: 'testCodeFailure'"))
    (is (str/includes? (:case/message kafka) "duration_ms: 0.1"))
    (is (= :skipped (:case/status refunds)) "a failing TODO is not a failure")))

(deftest bats-tap
  (let [rep (parsed "bats.tap")
        [_ sub div slow] (:report/cases rep)]
    (is (= ["addition works" "subtraction works" "division by zero" "slow path"]
           (mapv :case/id (:report/cases rep))))
    (is (= :failed (:case/status sub)))
    (is (str/includes? (:case/output sub) "test/math.bats, line 9") "trailing comments are output")
    (is (= "SKIP not implemented" (:case/message div)))
    (is (= :skipped (:case/status slow)) "the directive is case-insensitive")))

(deftest bail-out-tap
  (let [rep (parsed "bail-out.tap")]
    (is (= "database unreachable" (:report/bail-out rep)))
    (is (= {:passed 1 :failed 1 :error 3 :skipped 0} (:report/totals rep)))
    (is (= ["test 3" "test 4" "test 5"] (mapv :case/id (filter #(= :error (:case/status %)) (:report/cases rep)))))
    (is (str/includes? (:case/message (second (:report/cases rep))) "relation \"orders\" does not exist"))))

(deftest tap-edges
  (testing "a test the plan promised and nobody ran is an error"
    (is (= {:passed 1 :failed 0 :error 2 :skipped 0}
           (:report/totals (:ok (report/parse-tap "1..3\nok 2 - b\n"))))))
  (testing "unnumbered points count on from the last"
    (is (= {:passed 3 :failed 0 :error 0 :skipped 0}
           (:report/totals (:ok (report/parse-tap "ok\nok - two\nok\n1..3"))))))
  (testing "a description may carry an escaped #"
    (let [[c] (:report/cases (:ok (report/parse-tap "ok 1 - issue \\#12 # SKIP later\n1..1")))]
      (is (= "issue #12" (:case/id c)))
      (is (= "SKIP later" (:case/message c)))))
  (testing "Bail out! without a plan is an error case of its own"
    (let [rep (:ok (report/parse-tap "ok 1 - a\nBail out!"))]
      (is (= {:passed 1 :failed 0 :error 1 :skipped 0} (:report/totals rep)))
      (is (= "" (:report/bail-out rep)))))
  (testing "a TODO that passes passes"
    (is (= :passed (:case/status (first (:report/cases (:ok (report/parse-tap "ok 1 - x # TODO soon"))))))))
  (testing "a failing parent whose subtests all pass stays a case (a hook failed)"
    (is (= {"p/c" :passed "p" :failed}
           (by-status (:ok (report/parse-tap "    ok 1 - c\n    1..1\nnot ok 1 - p\n1..1"))))))
  (testing "malformed"
    (is (= :tap/no-tests (:reason (report/parse-tap "hello\nworld"))))
    (is (= :tap/not-text (:reason (report/parse-tap nil))))
    (is (= :tap/implausible-plan (:reason (report/parse-tap "1..999999999"))))))

;; ---------------------------------------------------------------------------
;; detect, merge, query
;; ---------------------------------------------------------------------------

(deftest detect-format
  (is (= :junit (report/detect-format (fixture "surefire.xml"))))
  (is (= :junit (report/detect-format (str "\uFEFF  " (fixture "pytest.xml")))))
  (is (= :tap (report/detect-format (fixture "node-test.tap"))))
  (is (= :tap (report/detect-format (fixture "bats.tap"))))
  (is (= :tap (report/detect-format "# preamble\nok 1 - a")))
  (is (nil? (report/detect-format "PASS src/sum.test.js")))
  (is (nil? (report/detect-format nil)))
  (is (= :format/unknown (:reason (br/parse "")))))

(defn- tap-cases [s]
  (mapv (juxt :case/id :case/status) (:report/cases (:ok (report/parse-tap s)))))

(def ^:private linear-budget-ms
  "Generous on purpose: each input below takes milliseconds when the parse is
   linear and minutes when it is quadratic, so a loaded machine never flakes
   it."
  60000)

(defn- bounded
  "`(f)`, or ::timeout when it does not return within `linear-budget-ms`."
  [f]
  (let [fut (future (f))
        v (deref fut linear-budget-ms ::timeout)]
    (when (= ::timeout v) (future-cancel fut))
    v))

(deftest regexes-stay-linear
  (let [pad (apply str (repeat 60000 " "))]
    (testing "long lines (ReDoS)"
      (doseq [s [(str "ok 1 - a" pad "x") (str "ok 1 - a" pad "# x")
                 (str "not ok" pad "#" pad) (str "ok 1 - " (apply str (repeat 200000 "#")))]]
        ;; 50 lines, as below: one line alone may slip under the bound when quadratic
        (let [s (str/join "\n" (repeat 50 s))]
          (is (r/ok? (bounded #(report/parse-tap s))) (pr-str (subs s 0 10))))))
    (testing "a whitespace run followed by a line terminator split-lines keeps"
      (doseq [nl ["\u2028" "\u2029" "\u0085"]
              s [(str "ok 1 -" pad nl "x") (str "not ok" pad nl "x") (str "ok 1 - a #" pad nl "x")
                 (str "Bail out!" pad nl "x") (str "1..3" pad nl "x")]]
        ;; 50 lines: milliseconds when linear, far past the bound when not
        (let [s (str/join "\n" (repeat 50 s))]
          (is (not= ::timeout (bounded #(report/parse-tap s))) (pr-str (subs s 0 10) nl))
          (is (not= ::timeout (bounded #(report/detect-format (str "zz\n" s)))) (pr-str (subs s 0 10) nl))))
      (is (= :tap (bounded #(report/detect-format (str "ok 1 -" pad "\u2028x")))))
      (is (= [["\u0085x" :failed]] (bounded #(tap-cases (str "not ok 1 -" pad "\u0085x"))))
          "U+0085 is neither \\s nor whitespace to str/trim: the description keeps it")
      (is (= [["x" :failed]] (bounded #(tap-cases (str "not ok 1 -" pad "\u2028x"))))
          "U+2028 is whitespace to str/trim, which drops it from the description"))
    (testing "YAML: blank lines before a duration"
      (let [yaml (str "ok 1 - a\n  ---\n" (apply str (repeat 200000 "  \n")) "  x: 1\n  ...\n1..1")]
        (is (r/ok? (bounded #(report/parse-tap yaml))))))
    (testing "a JUnit time that is a long run of digits"
      (is (nil? (bounded #(report/parse-seconds (str (apply str (repeat 200000 "1")) "x"))))))
    (testing "a 1 MB single line through :auto"
      (let [mb (apply str (repeat (* 1024 1024) " "))]
        (is (r/ok? (bounded #(br/parse (str "ok" mb "\u0085x")))))
        (is (r/ok? (bounded #(br/parse (str "ok 1 - a" mb "\u2028x")))))
        (is (= :format/unknown (:reason (bounded #(br/parse (str "zz" mb "\u2028x"))))))))))

(deftest parse-seconds
  (testing "a comma as the decimal separator"
    (is (= 0.123 (report/parse-seconds "0,123")))
    (is (= 12.5 (report/parse-seconds "12,5")))
    (is (= 1.2345 (report/parse-seconds "1,2345"))))
  (testing "thousands separators are not supported: nil, never a guess"
    (is (nil? (report/parse-seconds "1,234")))
    (is (nil? (report/parse-seconds "1,234.5")))
    (is (nil? (report/parse-seconds "1,234,567")))
    (is (nil? (report/parse-seconds "1,2.3"))))
  (testing "plain and exponent forms"
    (is (= 1.5 (report/parse-seconds " 1.5 ")))
    (is (= 0.5 (report/parse-seconds ".5")))
    (is (= 3.0 (report/parse-seconds "3.")))
    (is (= 1500.0 (report/parse-seconds "1.5e3")))
    (is (nil? (report/parse-seconds "1e999")))
    (is (nil? (report/parse-seconds "NaN")))
    (is (nil? (report/parse-seconds "")))
    (is (nil? (report/parse-seconds nil)))))

(deftest subtest-plan-shortfall
  (testing "a test a subtest's plan promised and that never ran is an error under its parent"
    (let [rep (:ok (report/parse-tap "    1..3\n    ok 1 - c\nnot ok 1 - p\n1..1"))]
      (is (= {"p/c" :passed "p/test 2" :error "p/test 3" :error} (by-status rep)))
      (is (= {:passed 1 :failed 0 :error 2 :skipped 0} (:report/totals rep)))))
  (testing "nested two deep"
    (is (= {"p/q/a" :passed "p/q/test 2" :error "p/b" :passed}
           (by-status (:ok (report/parse-tap (str "        ok 1 - a\n        1..2\n    not ok 1 - q\n"
                                                  "    ok 2 - b\n    1..2\nnot ok 1 - p\n1..1")))))))
  (testing "a subtest split by a blank line or stray output is one subtest: no false error"
    (is (= {"p/a" :passed "p/b" :passed}
           (by-status (:ok (report/parse-tap "    1..2\n\n    ok 1 - a\n    ok 2 - b\nok 1 - p\n1..1")))))
    (is (= {"p/a" :passed "p/b" :passed}
           (by-status (:ok (report/parse-tap "    ok 1 - a\nstray\n    ok 2 - b\n    1..2\nok 1 - p\n1..1")))))
    (is (= {"p/a" :passed "p/test 2" :error}
           (by-status (:ok (report/parse-tap "    1..2\n\n    ok 1 - a\nok 1 - p\n1..1"))))
        "and its shortfall still counts, once"))
  (testing "a subtest no point closes is an error taking the closing point's number"
    (is (= [["test 1/a" :passed] ["test 1" :error] ["test 2" :error]]
           (tap-cases "1..2\n    1..3\n    ok 1 - a\n")))
    (is (= [["test 1/a" :passed] ["test 1" :error]]
           (tap-cases "1..1\n# Subtest: p\n    1..3\n    ok 1 - a\n")))
    (is (not (report/passed? (:ok (report/parse-tap "1..1\n# Subtest: p\n    1..3\n    ok 1 - a\n"))))
        "a stream cut mid-subtest never passes")
    (is (= [["test 1/a" :passed] ["test 1" :error]]
           (tap-cases "1..1\n# Subtest: p\n    1..3\n    ok 1 - a\nBail out! db")))
    (is (= [["test 1/a" :passed] ["test 1/b" :passed] ["test 1" :error] ["test 2" :error]]
           (tap-cases "1..2\n    1..5\n    ok 1 - a\n    ok 2 - b\n")))
    (is (= [["test 1/a" :passed] ["test 1" :error] ["test 2" :error]]
           (tap-cases "1..2\n    1..3\n    ok 1 - a\nBail out! db"))
        "a bail-out inside a subtest: ids never collide")
    (is (= [["a" :passed]] (tap-cases "ok 1 - a\n    stray indented\n1..1"))
        "deeper stray output with no point or plan is no subtest")
    (is (= [["test 2" :passed] ["test 1" :passed] ["test 3/a" :passed] ["test 3" :error]]
           (tap-cases "1..2\nok 2\nok 1\n    ok 1 - a\n"))
        "points out of order: the unclosed subtest takes a number none of them holds (review 3, F2)"))
  (testing "ids repeating a long parent description over many leaves read as hostile (review 3, F1)"
    (let [s (str (apply str (repeat 3000 "    ok\n")) "ok 1 - " (apply str (repeat 60000 "d")) "\n1..1")]
      (is (= :tap/implausible-ids (:reason (bounded #(report/parse-tap s))))))
    (is (= 300 (count (tap-cases (str (apply str (repeat 300 "    ok\n")) "ok 1 - " (apply str (repeat 60000 "d")) "\n1..1"))))
        "18 M id characters are still a report")
    (let [s (str (apply str (repeat 3000 "    ok\n")) "not ok 1 - " (apply str (repeat 60000 "d")) "\n1..1")]
      (is (= :tap/implausible-ids (:reason (bounded #(report/parse-tap s))))
          "under a failing parent too, whose passing subtree is realized to judge it"))
    (testing "nested: every level's prefixing is charged"
      (let [d (apply str (repeat 60000 "d"))
            s (str (apply str (repeat 3000 "        ok\n")) "    ok 1 - " d "\n    1..1\nnot ok 1 - " d "\n1..1")]
        (is (= :tap/implausible-ids (:reason (bounded #(report/parse-tap s))))))))
  (testing "a split never breaks a subtest, at any depth (review 2, MAJOR 1)"
    (doseq [gap ["" "stray" "# note"]]
      (is (= {"p/a" :passed "p/q/b" :passed "p/q/c" :passed}
             (by-status (:ok (report/parse-tap (str "    ok 1 - a\n        ok 1 - b\n" gap "\n        ok 2 - c\n"
                                                    "        1..2\n    ok 2 - q\n    1..2\nok 1 - p\n1..1")))))
          (pr-str gap))
      (is (= {"p/q/a" :passed "p/q/b" :passed}
             (by-status (:ok (report/parse-tap (str "        ok 1 - a\n" gap "\n        ok 2 - b\n        1..2\n"
                                                    "    ok 1 - q\n    1..1\nok 1 - p\n1..1")))))
          (str "depth 2 " (pr-str gap)))
      (is (= {"p/q/r/a" :passed "p/q/r/b" :passed}
             (by-status (:ok (report/parse-tap (str "            ok 1 - a\n" gap "\n            ok 2 - b\n            1..2\n"
                                                    "        ok 1 - r\n        1..1\n    ok 1 - q\n    1..1\nok 1 - p\n1..1")))))
          (str "depth 3 " (pr-str gap)))
      (is (= {"p/a" :passed "p/b" :passed}
             (by-status (:ok (report/parse-tap (str "    ok - a\n" gap "\n    ok - b\n    1..2\nok 1 - p\n1..1")))))
          (str "unnumbered " (pr-str gap))))
    (is (= {"p/q/a" :passed "p/q/b" :passed}
           (by-status (:ok (report/parse-tap "        1..2\n\n        ok 1 - a\n        ok 2 - b\n    ok 1 - q\nok 1 - p\n1..1"))))
        "a plan two deep belongs to the subtest two deep")
    (is (= {"p/q/a" :passed "p/q/b" :passed "p/q/test 3" :error}
           (by-status (:ok (report/parse-tap (str "        1..3\n\n        ok 1 - a\n        ok 2 - b\n    ok 1 - q\n"
                                                  "    1..1\nok 1 - p\n1..1")))))
        "and its shortfall is reported there, not lost"))
  (testing "a subtest plan promising far more than ran reads as broken"
    (is (= :tap/implausible-plan
           (:reason (bounded #(report/parse-tap "    1..99999999\n    ok 1 - c\nok 1 - p\n1..1")))))
    (is (= :tap/implausible-plan
           (:reason (bounded #(report/parse-tap
                               (apply str (concat (repeat 3 "    1..6000\n    ok 1 - c\nok 1 - p\n")
                                                  ["1..3"]))))))
        "the shortfall budget is shared by every subtest of a parse")))

(deftest review-regressions
  (testing "an unterminated YAML block never swallows later test points"
    (is (= [["a" :passed] ["b" :failed] ["c" :passed]]
           (tap-cases "ok 1 - a\n  ---\n  x: 1\nnot ok 2 - b\nok 3 - c\n1..3")))
    (is (= [["a" :passed] ["b" :failed]] (tap-cases "ok 1 - a\n---\nnot ok 2 - b"))))
  (testing "a directive is the word skip, skipped or todo standing alone"
    (is (= [["handle #TODOs" :passed] ["foo#skip-list" :passed] ["x" :skipped] ["y" :skipped]
            ;; TAP 14: whitespace after # is optional, so this one is a TODO
            ["fix" :skipped]]
           (tap-cases "ok 1 - handle #TODOs\nok 2 - foo#skip-list\nok 3 - x # SKIP: why\nok 4 - y # skipped\nnot ok 5 - fix #todo list"))))
  (testing "a number must stand alone"
    (is (= [["123abc" :passed]] (tap-cases "ok 123abc"))))
  (testing "a byte order mark is ignored"
    (is (= [["a" :passed]] (tap-cases "\uFEFFok 1 - a\n1..1")))
    (is (= {:passed 1 :failed 0 :error 0 :skipped 0}
           (:report/totals (:ok (br/parse "\uFEFF<testsuite><testcase name='a'/></testsuite>"))))))
  (testing "read-reports answers a Result for a nil dir"
    (is (r/err? (br/read-reports nil)))))

(deftest foreign-xml-beside-reports
  (let [dir (doto (java.io.File/createTempFile "hc8-reports" "") (.delete) (.mkdirs))
        foreign (str (io/file dir "failsafe-summary.xml"))]
    (try
      (spit (io/file dir "TEST-a.xml") (fixture "surefire.xml"))
      (spit (io/file dir "failsafe-summary.xml") "<failsafe-summary result=\"255\"><completed>4</completed></failsafe-summary>")
      (testing ":auto skips XML that is not JUnit and says what it skipped and why"
        (let [rep (:ok (br/read-reports dir))]
          (is (report/valid-report? rep))
          (is (= 4 (count (:report/cases rep))))
          (is (= [{:file foreign :reason :junit/unknown-root}] (:report/skipped-files rep)))))
      (testing "a declared :junit fails fast on it"
        (is (= :junit/unknown-root (:reason (br/read-reports dir :junit)))))
      (testing "a directory whose every file is skipped still says which and why"
        (.delete (io/file dir "TEST-a.xml"))
        (let [res (br/read-reports dir)]
          (is (= :report/none (:error res)))
          (is (= [{:file foreign :reason :junit/unknown-root}] (:skipped-files res)))
          (is (string? (:hint res)))))
      (finally (run! #(.delete ^java.io.File %) (reverse (file-seq dir)))))))

(deftest declared-format
  (testing ":suite/report-format :auto | :junit | :tap"
    (is (= :junit (:report/format (:ok (br/parse (fixture "pytest.xml") :junit)))))
    (is (= :tap (:report/format (:ok (br/parse (fixture "bats.tap") :tap)))))
    (is (= (br/parse (fixture "bats.tap")) (br/parse (fixture "bats.tap") :auto)))
    (is (= :tap/no-tests (:reason (br/parse (fixture "pytest.xml") :tap))) "a declared format is not second-guessed")
    (is (= :xml/unparseable (:reason (br/parse (fixture "bats.tap") :junit))))
    (is (= :format/unsupported (:reason (br/parse "ok 1" :xunit))))
    (is (= br/formats #{:auto :junit :tap}))
    (is (= 4 (count (:report/cases (:ok (br/read-report (io/resource "reports/bats.tap") :tap))))))))

(deftest merge-and-query
  (let [reps (map parsed ["surefire.xml" "bats.tap" "bail-out.tap"])
        merged (report/merge-reports reps)]
    (is (report/valid-report? merged))
    (is (= :mixed (:report/format merged)))
    (is (= (apply merge-with + (map :report/totals reps)) (:report/totals merged)))
    (is (= (mapcat :report/cases reps) (:report/cases merged)))
    (is (= "database unreachable" (:report/bail-out merged)))
    (is (= 7 (count (report/failed-cases merged))))
    (is (not (report/passed? merged)))
    (is (= :tap (:report/format (report/merge-reports [(parsed "bats.tap") (parsed "node-test.tap")]))))
    (is (report/passed? (report/merge-reports [])))))

(deftest r3-m3-each-tap-file-records-its-plan
  (let [ok (fn [t] (:ok (report/parse-tap t)))]
    (is (= [{:plan 2 :points 2}] (:report/tap-plans (ok "1..2\nok 1\nok 2\n"))))
    (is (= [{:plan nil :points 2}] (:report/tap-plans (ok "ok 1\nok 2\n"))) "no plan line")
    (is (= [{:plan 1 :points 1}] (:report/tap-plans (ok "1..1\n    1..2\n    ok 1\n    ok 2\nok 1 - sub\n")))
        "only the top level counts; a subtest's plan is its own")
    (is (report/valid-report? (ok "ok 1\n")))
    (let [merged (report/merge-reports [(ok "1..1\nok 1\n") (ok "ok 1\n")])]
      (is (= [{:plan 1 :points 1} {:plan nil :points 1}] (:report/tap-plans merged)) "one row per file")
      (is (= :tap/no-plan (report/tap-plan-problem merged)) "one planless file is enough"))
    (is (= :tap/plan-mismatch (report/tap-plan-problem (ok "1..3\nok 1\n"))))
    (is (nil? (report/tap-plan-problem (ok "ok 1\nok 2\n1..2\n"))) "a plan after the tests counts")
    (is (nil? (report/tap-plan-problem {:report/format :junit :report/cases [] :report/totals {}}))
        "a report holding no TAP file has no plan problem")))

(deftest read-reports-from-a-directory
  (let [res (br/read-reports (io/file (io/resource "reports")))]
    (is (r/ok? res))
    (is (= 28 (count (:report/cases (:ok res)))))
    (is (= {:passed 7 :failed 7 :error 6 :skipped 8} (:report/totals (:ok res)))))
  (is (= :report/none (:error (br/read-reports (io/file (io/resource "reports") "nowhere")))))
  (is (= :report/unreadable (:error (br/read-report "/nonexistent/report.xml")))))

;; ---------------------------------------------------------------------------
;; Properties: a test-only renderer, parsed back
;; ---------------------------------------------------------------------------

(defn- esc [s]
  (-> s (str/replace "&" "&amp;") (str/replace "<" "&lt;") (str/replace ">" "&gt;")
      (str/replace "\"" "&quot;") (str/replace "'" "&apos;")))

(def ^:private gen-word
  (gen/fmap (fn [[c cs]] (str/trim (apply str c cs)))
            (gen/tuple gen/char-alpha (gen/vector (gen/elements (seq "abcXYZ019 _.-[]<>&\"'é")) 0 12))))

(def ^:private gen-time
  (gen/one-of [(gen/return nil)
               (gen/fmap #(/ (double %) 1000.0) (gen/choose 0 1000000))]))

(def gen-junit-case
  (gen/let [suite (gen/one-of [(gen/return nil) gen-word])
            classname (gen/one-of [(gen/return nil) gen-word])
            nm gen-word
            status (gen/elements report/statuses)
            t gen-time
            msg (gen/one-of [(gen/return nil) gen-word])]
    (let [classname (when (not= classname nm) classname)]
      {:suite suite
       :case {:case/id (report/junit-case-id suite classname nm)
              :case/name nm :case/classname classname :case/status status :case/time-s t
              :case/message (when (not= :passed status) msg) :case/output nil}})))

(defn- render-junit [entries]
  (str "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<testsuites>\n"
       (apply str
              (for [{:keys [suite] c :case} entries
                    :let [{:case/keys [name classname status time-s message]} c
                          attrs (str " name=\"" (esc name) "\""
                                     (when classname (str " classname=\"" (esc classname) "\""))
                                     (when time-s (str " time=\"" time-s "\"")))
                          body (case status
                                 :passed ""
                                 :failed (str "<failure" (when message (str " message=\"" (esc message) "\"")) "/>")
                                 :error (str "<error" (when message (str " message=\"" (esc message) "\"")) "/>")
                                 :skipped (str "<skipped" (when message (str " message=\"" (esc message) "\"")) "/>"))
                          tc (str "<testcase" attrs ">" body "</testcase>")]]
                (if suite (str "  <testsuite name=\"" (esc suite) "\">" tc "</testsuite>\n") (str "  " tc "\n"))))
       "</testsuites>\n"))

(defspec junit-round-trips 200
  (prop/for-all [entries (gen/vector gen-junit-case 0 15)]
    (let [cases (mapv :case entries)
          res (br/parse (render-junit entries))
          back (:ok res)]
      (and (r/ok? res)
           (report/valid-report? back)
           (= cases (:report/cases back))
           (= (report/totals cases) (:report/totals back))))))

(def ^:private gen-desc
  (gen/fmap (fn [[c cs]] (str/trim (apply str c cs)))
            (gen/tuple gen/char-alpha (gen/vector (gen/elements (seq "abcXYZ019 _.-[]:/é")) 0 12))))

(def gen-tap-case
  (gen/tuple gen-desc (gen/elements report/statuses)))

(defn- render-tap
  "TAP for [desc status] pairs: an :error is a test that never ran."
  [pairs]
  (str "TAP version 14\n1.." (count pairs) "\n"
       (apply str (map-indexed (fn [i [desc status]]
                                 (case status
                                   :passed (str "ok " (inc i) " - " desc "\n")
                                   :failed (str "not ok " (inc i) " - " desc "\n  ---\n  at: x\n  ...\n")
                                   :skipped (str "ok " (inc i) " - " desc " # SKIP why\n")
                                   :error ""))
                               pairs))))

(defn- expected-tap [pairs]
  (let [indexed (map-indexed vector pairs)
        ran (remove #(= :error (second (second %))) indexed)
        missing (filter #(= :error (second (second %))) indexed)]
    (concat (map (fn [[_ [desc status]]] [desc status]) ran)
            (map (fn [[i _]] [(str "test " (inc i)) :error]) missing))))

(defspec tap-round-trips 200
  (prop/for-all [pairs (gen/vector gen-tap-case 0 15)]
    (let [res (report/parse-tap (render-tap pairs))
          back (:ok res)]
      (and (r/ok? res)
           (report/valid-report? back)
           (= (expected-tap pairs) (map (juxt :case/id :case/status) (:report/cases back)))
           (= (report/totals (map (fn [[_ s]] {:case/status s}) pairs)) (:report/totals back))))))

(defn- all-counted? [rep]
  (= (:report/totals rep)
     (into {} (map (fn [s] [s (count (filter #(= s (:case/status %)) (:report/cases rep)))]))
           report/statuses)))

(defspec totals-always-equal-per-status-counts 200
  (prop/for-all [entries (gen/vector gen-junit-case 0 20)
                 pairs (gen/vector gen-tap-case 0 20)]
    (let [a (report/->report :junit (map :case entries))
          b (:ok (report/parse-tap (render-tap pairs)))]
      (and (all-counted? a) (all-counted? b) (all-counted? (report/merge-reports [a b]))))))

(def ^:private gen-noise
  (gen/one-of
   [gen/string
    gen/string-ascii
    (gen/fmap #(str "<" %) gen/string-ascii)
    (gen/fmap #(str/join "\n" %)
              (gen/vector (gen/one-of [(gen/elements ["ok" "not ok" "1..3" "1..x" "---" "..." "Bail out!"
                                                      "TAP version 13" "# SKIP" "ok 9999999999999999999"
                                                      "<testsuite>" "<testcase name='a'>" "</testsuites>"
                                                      "    ok 1 - deep" "        not ok 2 # todo" "  ---"])
                                       gen/string-ascii])
                          0 30))]))

(defspec parse-never-throws 500
  (prop/for-all [s gen-noise]
    (let [res (try (br/parse s) (catch Throwable t {:thrown t}))]
      (and (not (:thrown res))
           (or (and (r/ok? res) (report/valid-report? (:ok res)) (all-counted? (:ok res)))
               (= :report/malformed (:error res)))))))

;; Well-formed nested TAP: a level is {:first? plan-before-points :nodes [..]},
;; each node nil (a leaf point) or a deeper level (the subtest its point closes).
(defn- gen-level [depth]
  (gen/let [first? gen/boolean
            nodes (gen/vector (if (< depth 3)
                                (gen/frequency [[2 (gen/return nil)] [1 (gen-level (inc depth))]])
                                (gen/return nil))
                              1 3)]
    {:first? first? :nodes nodes}))

(defn- render-level
  "Lines of `level`, `d` deep, its points `ok i - t<i>`; the level whose id
   prefix is `short` plans one test more than it has."
  [{:keys [first? nodes]} d prefix short]
  (let [pad (apply str (repeat (* 4 d) " "))
        plan [(str pad "1.." (cond-> (count nodes) (= prefix short) inc))]
        body (mapcat (fn [i kid]
                       (concat (when kid (render-level kid (inc d) (str prefix "t" (inc i) "/") short))
                               [(str pad "ok " (inc i) " - t" (inc i))]))
                     (range) nodes)]
    (if first? (concat plan body) (concat body plan))))

(defn- leaf-ids [{:keys [nodes]} prefix]
  (mapcat (fn [i kid]
            (let [id (str prefix "t" (inc i))]
              (if kid (leaf-ids kid (str id "/")) [id])))
          (range) nodes))

(defn- level-prefixes
  "[prefix level] of `level` and of every subtest under it."
  [level prefix]
  (cons [prefix level]
        (mapcat (fn [i kid] (when kid (level-prefixes kid (str prefix "t" (inc i) "/"))))
                (range) (:nodes level))))

(def ^:private gen-noise-lines
  "Blank lines and stray output, at any depth, to insert anywhere."
  (gen/vector (gen/tuple gen/nat (gen/elements ["" "  " "stray" "# note" "    stray" "    # note"
                                                "        stray" "            x" "        # deep"]))
              0 6))

(defn- with-noise [lines noise]
  (reduce (fn [v [pos line]]
            (let [i (mod pos (inc (count v)))]
              (into (conj (subvec v 0 i) line) (subvec v i))))
          (vec lines) noise))

(defspec noise-never-breaks-a-subtest 300
  (prop/for-all [top (gen-level 0)
                 noise gen-noise-lines]
    (let [res (report/parse-tap (str/join "\n" (with-noise (render-level top 0 "" nil) noise)))
          cases (:report/cases (:ok res))
          ids (map :case/id cases)]
      (and (r/ok? res)
           (report/passed? (:ok res))
           (every? #(= :passed (:case/status %)) cases)
           (apply distinct? ids)
           (= (leaf-ids top "") ids)))))

(defspec a-short-plan-fails-at-its-own-path 300
  (prop/for-all [[top [prefix level]] (gen/bind (gen-level 0)
                                                (fn [top] (gen/tuple (gen/return top)
                                                                     (gen/elements (level-prefixes top "")))))
                 noise gen-noise-lines]
    (let [res (report/parse-tap (str/join "\n" (with-noise (render-level top 0 "" prefix) noise)))
          cases (:report/cases (:ok res))
          bad (filter #(not= :passed (:case/status %)) cases)]
      (and (r/ok? res)
           (= [[(str prefix "test " (inc (count (:nodes level)))) :error]]
              (map (juxt :case/id :case/status) bad))
           (= (leaf-ids top "") (map :case/id (remove (set bad) cases)))
           (apply distinct? (map :case/id cases))))))
