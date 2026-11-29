(ns instant.log-config-test
  (:require
   [clojure.string :as string]
   [clojure.test :refer [deftest is testing]]
   [instant.log-config :as log-config]
   [instant.util.tracer :as tracer])
  (:import
   (ch.qos.logback.classic Level LoggerContext)
   (ch.qos.logback.classic.spi LoggingEvent)
   (io.opentelemetry.api.trace Span)
   (io.opentelemetry.sdk.trace SdkTracerProvider)
   (java.nio.charset StandardCharsets)
   (org.slf4j.event KeyValuePair)))

(defn parse-logfmt
  "The fields of one logfmt line, as [key value] pairs in their order."
  [^String line]
  (let [n (count line)]
    (loop [i 0
           fields []]
      (if (<= n i)
        fields
        (let [eq (string/index-of line "=" i)
              k (subs line i eq)
              [v end] (if (= \" (.charAt line (inc eq)))
                        (loop [j (+ eq 2)
                               sb (StringBuilder.)]
                          (let [c (.charAt line j)]
                            (case c
                              \" [(str sb) (inc j)]
                              \\ (recur (+ j 2)
                                        (.append sb (case (.charAt line (inc j))
                                                      \n \newline
                                                      \r \return
                                                      \t \tab
                                                      (.charAt line (inc j)))))
                              (recur (inc j) (.append sb c)))))
                        (let [end (or (string/index-of line " " eq) n)]
                          [(subs line (inc eq) end) end]))]
          (recur (inc end) (conj fields [k v])))))))

(defn fields-of
  "The logfmt line of `bytes` without its newline, and its fields, checked to
   be one line with each key once."
  [^bytes bytes]
  (let [line (String. bytes StandardCharsets/UTF_8)]
    (is (string/ends-with? line "\n"))
    (let [line (subs line 0 (dec (count line)))
          fields (parse-logfmt line)]
      (is (not (string/includes? line "\n")))
      (is (apply distinct? (map first fields)))
      {:line line
       :fields (into {} fields)})))

(defn encode [event]
  (fields-of (log-config/event->logfmt-bytes event)))

(defn event
  ^LoggingEvent [^String message ^Throwable t key-values]
  (let [logger (.getLogger (LoggerContext.) "instant.test")
        event (LoggingEvent. "instant.test" logger Level/WARN message t nil)]
    (doseq [[k v] key-values]
      (.addKeyValuePair event (KeyValuePair. k v)))
    event))

(deftest a-line-holds-its-span-and-its-key-values
  (let [provider (.build (SdkTracerProvider/builder))
        span (.startSpan (.spanBuilder (.get provider "test") "test-span"))
        trace-id (.getTraceId (.getSpanContext ^Span span))]
    (try
      (testing "outside a span"
        (let [{:keys [fields]} (encode (event "a \"quoted\"\nline" nil {"instant_type" "x.y"}))]
          (is (= "WARN" (fields "level")))
          (is (= "a \"quoted\"\nline" (fields "message")))
          (is (= "instant.test" (fields "logger")))
          (is (= "x.y" (fields "instant_type")))
          (is (not (contains? fields "trace_id")))
          (is (contains? fields "timestamp"))))

      (testing "inside a span"
        (let [{:keys [fields]} (binding [tracer/*span* span]
                                 (encode (event "inside" nil {})))]
          (is (= trace-id (fields "trace_id")))))
      (finally
        (.end ^Span span)
        (.close provider)))))

(deftest an-exception-keeps-its-data-and-causes
  (let [cause (ex-info "inner" {:detail "a\nb"})
        t (ex-info "outer" {:instant.util.exception/type :instant.util.exception/sql-exception} cause)
        {:keys [line fields]} (encode (event "failed" t {}))
        trace (fields "exception_stacktrace")]
    (is (= "clojure.lang.ExceptionInfo" (fields "exception_type")))
    (is (= "outer" (fields "exception_message")))
    (is (string/starts-with? trace "clojure.lang.ExceptionInfo: outer "))
    (is (re-find #"^[^\n]*:instant.util.exception/sql-exception\}\n\tat " trace))
    (is (string/includes? trace "\nCaused by: clojure.lang.ExceptionInfo: inner {:detail \"a\\nb\"}\n\tat "))
    (testing "and a cause leaves out the frames it shares"
      (is (re-find #"\nCaused by: [^\n]*(\n\tat [^\n]*)*\n\t\.\.\. \d+ common frames omitted$" trace)))
    (is (string/includes? line "exception_stacktrace=\"clojure.lang.ExceptionInfo: outer"))))
