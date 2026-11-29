package edu.hse.concurrency.metrics;

sealed interface StoredMetric permits EventCounter, ValueGauge, HistogramTimer {}
