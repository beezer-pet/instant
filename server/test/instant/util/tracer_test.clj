(ns instant.util.tracer-test
  (:require
   [clojure.string :as string]
   [clojure.test :as test :refer [deftest is testing]]
   [instant.flags :as flags]
   [instant.util.exception :as ex]
   [instant.util.logging-exporter :as logging-exporter]
   [instant.util.tracer :as tracer])
  (:import
   (ch.qos.logback.classic Level Logger)
   (ch.qos.logback.classic.spi ILoggingEvent)
   (ch.qos.logback.core.read ListAppender)
   (io.opentelemetry.api.trace Span Tracer)
   (io.opentelemetry.sdk.common CompletableResultCode)
   (io.opentelemetry.sdk.trace SdkTracerProvider)
   (io.opentelemetry.sdk.trace.data ExceptionEventData SpanData)
   (io.opentelemetry.sdk.trace.export SimpleSpanProcessor SpanExporter)
   (java.io IOException)
   (java.nio.channels ClosedChannelException)
   (java.util.concurrent ExecutionException)
   (org.slf4j LoggerFactory)
   (org.slf4j.event KeyValuePair)))

(defn capturing-exporter ^SpanExporter [exported]
  (reify SpanExporter
    (export [_this spans]
      (swap! exported into spans)
      (CompletableResultCode/ofSuccess))
    (flush [_this]
      (CompletableResultCode/ofSuccess))
    (shutdown [_this]
      (CompletableResultCode/ofSuccess))))

(defn start-span ^Span [^Tracer otel-tracer ^String span-name]
  (.startSpan (.spanBuilder otel-tracer span-name)))

(defn exported-span-names
  "Records an ok span, an error span and a span with a silenced exception,
   and returns the names of the spans that reached the wrapped exporter."
  []
  (let [exported (atom [])
        provider (-> (SdkTracerProvider/builder)
                     (.addSpanProcessor (SimpleSpanProcessor/create
                                         (tracer/make-honeycomb-exporter
                                          (capturing-exporter exported))))
                     (.build))
        otel-tracer (.get provider "test")]
    (try
      (.end (start-span otel-tracer "ok"))

      (let [span (start-span otel-tracer "error")]
        (tracer/add-exception! span (Exception. "oops") {:escaping? false})
        (.end span))

      (let [span (start-span otel-tracer "silenced")]
        (tracer/with-exceptions-silencer [silence!]
          (silence! true)
          (tracer/add-exception! span (Exception. "oops") {:escaping? false}))
        (.end span))

      (map (fn [^SpanData span] (.getName span)) @exported)
      (finally
        (.close provider)))))

(deftest honeycomb-exporter-respects-error-spans-only-toggle
  (testing "exports every span by default"
    (binding [flags/*toggle-overrides* {:honeycomb-error-spans-only? false}]
      (is (= ["ok" "error" "silenced"] (exported-span-names)))))

  (testing "only exports error spans when the toggle is on"
    (binding [flags/*toggle-overrides* {:honeycomb-error-spans-only? true}]
      (is (= ["error"] (exported-span-names))))))

(defn key-values [^ILoggingEvent event]
  (into {} (map (fn [^KeyValuePair kv] [(.-key kv) (.-value kv)]))
        (.getKeyValuePairs event)))

(defn logged
  "Records `exception` on a span as the span it escapes, with the span log
   off as on a self-hosted server, and returns the span's trace id, the
   events the tracer logged for it and the exported span."
  [exception]
  (let [exported (atom [])
        provider (-> (SdkTracerProvider/builder)
                     (.addSpanProcessor (SimpleSpanProcessor/create
                                         (capturing-exporter exported)))
                     (.build))
        span (start-span (.get provider "test") "test-span")
        trace-id (.getTraceId (.getSpanContext span))
        ^Logger logger (LoggerFactory/getLogger "instant.util.tracer")
        appender (doto (ListAppender.) (.start))]
    (.addAppender logger appender)
    (.setAdditive logger false)
    (try
      (with-redefs [logging-exporter/log-spans? false]
        (binding [test/*report-counters* nil]
          (tracer/add-exception! span exception {:escaping? true})))
      (.end span)
      {:trace-id trace-id
       :events (filterv (fn [event]
                          (= trace-id (get (key-values event) "trace_id")))
                        (.-list appender))
       :span (first @exported)}
      (finally
        (.detachAppender logger appender)
        (.setAdditive logger true)
        (.close provider)))))

(defn caught [f]
  (try (f) (catch Exception e e)))

(defn refused []
  (caught #(ex/assert-permitted! :perms-pass? ["books" :object] false)))

(deftest a-handled-outcome-is-one-line
  (doseq [[label exception type message]
          [["a refused write" (refused)
            "permission-denied" "Permission denied: not perms-pass?"]
           ["a message with a newline"
            (caught #(ex/throw+ {::ex/type ::ex/record-not-unique
                                 ::ex/message "Record not unique\n  Detail: Key (id)=(1) already exists."}))
            "record-not-unique" "Record not unique\n  Detail: Key (id)=(1) already exists."]
           ["an instant exception inside another"
            (ExecutionException. (caught #(ex/throw-session-missing! 1)))
            "session-missing" "Session missing for id: 1"]
           ["a closed websocket"
            (IOException. "UT002002: Channel is closed")
            "connection-closed" "java.io.IOException: UT002002: Channel is closed"]
           ["a closed channel"
            (ClosedChannelException.)
            "connection-closed" "java.nio.channels.ClosedChannelException"]]]
    (testing label
      (let [{:keys [events trace-id ^SpanData span]} (logged exception)
            [^ILoggingEvent event] events
            line (.getFormattedMessage event)]
        (is (= 1 (count events)))
        (is (= Level/INFO (.getLevel event)))
        (is (nil? (.getThrowableProxy event)))
        (is (not (string/includes? line "\n")))
        (is (string/includes? line (str "instant_type=" type)))
        (is (string/includes? line (str "trace_id=" trace-id)))
        (is (string/includes? line (-> message
                                       (string/replace "\n" "\\n")
                                       (string/replace "\"" "\\\""))))
        (is (= {"instant_type" type "trace_id" trace-id}
               (key-values event)))
        (testing "and the span keeps the exception"
          (is (= [exception]
                 (keep (fn [e]
                         (when (instance? ExceptionEventData e)
                           (.getException ^ExceptionEventData e)))
                       (.getEvents span)))))))))

(deftest a-failure-keeps-its-trace
  (doseq [[label exception]
          [["an unknown exception" (Exception. "boom")]
           ["an error" (AssertionError. "boom")]
           ["an instant exception of no handled type"
            (caught #(ex/throw+ {::ex/type ::ex/sql-exception
                                 ::ex/message "SQL Exception: deadlock-detected"}))]
           ["a socket error that is not a closed channel"
            (caught #(ex/throw-socket-error! 1 (IOException. "Connection reset by peer")))]
           ["a failed rollback after a refused write"
            (ex-info "Unable to rollback transaction"
                     {:rollback (Exception. "connection lost") :handling (refused)})]]]
    (testing label
      (let [{:keys [events trace-id]} (logged exception)
            [^ILoggingEvent event] events]
        (is (= 1 (count events)))
        (is (= Level/ERROR (.getLevel event)))
        (is (= (.getName (class exception))
               (some-> event .getThrowableProxy .getClassName)))
        (is (= {"trace_id" trace-id} (key-values event)))))))
