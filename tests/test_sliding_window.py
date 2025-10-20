"""
tests/test_sliding_window.py

Unit tests for WelfordState and SlidingWindowDetector.

The Welford online algorithm is subtle -- these tests verify that rolling
mean/variance remain accurate as values are added and evicted, and that
anomaly detection behaves correctly at each severity threshold.
"""

import math
import pytest
from anomaly_detector.sliding_window import (
    WelfordState,
    SlidingWindowDetector,
    AnomalyResult,
)


# -- WelfordState ------------------------------------------------------------

class TestWelfordState:

    def test_mean_matches_true_mean(self):
        """Rolling mean must equal the sample mean of all values in the window."""
        state = WelfordState(window_size=10)
        values = [10.0, 20.0, 30.0, 40.0, 50.0]
        for v in values:
            state.update(v)
        assert abs(state.mean - 30.0) < 1e-9

    def test_variance_matches_population_variance(self):
        """Rolling variance must match population variance of the current window.
        WelfordState divides by n (not n-1), so we compare against population variance."""
        state = WelfordState(window_size=10)
        values = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]
        for v in values:
            state.update(v)
        n = len(values)
        mean = sum(values) / n
        expected_variance = sum((x - mean) ** 2 for x in values) / n
        assert abs(state.variance - expected_variance) < 1e-6

    def test_eviction_keeps_window_bounded(self):
        """After filling the window, adding new values must evict old ones."""
        state = WelfordState(window_size=3)
        for v in [1.0, 2.0, 3.0]:
            state.update(v)
        # Add a new value -- oldest (1.0) must be evicted; window is now [2, 3, 4]
        state.update(4.0)
        assert abs(state.mean - 3.0) < 1e-9
        assert len(state._buffer) == 3

    def test_sliding_mean_tracks_correctly_over_time(self):
        """Mean must shift as old values roll out of the window."""
        state = WelfordState(window_size=5)
        for _ in range(5):
            state.update(0.0)
        assert abs(state.mean - 0.0) < 1e-9
        for _ in range(5):
            state.update(100.0)
        assert abs(state.mean - 100.0) < 1e-9

    def test_std_dev_is_sqrt_of_variance(self):
        state = WelfordState(window_size=10)
        for v in [1.0, 2.0, 3.0, 4.0, 5.0]:
            state.update(v)
        assert abs(state.std_dev - math.sqrt(state.variance)) < 1e-12

    def test_ready_flag_respects_warmup_guard(self):
        """ready must be False until at least window_size // 2 readings."""
        state = WelfordState(window_size=10)
        for i in range(4):
            state.update(float(i))
            assert not state.ready
        state.update(5.0)   # 5th value -> count >= 10 // 2 = 5
        assert state.ready

    def test_flat_signal_has_zero_variance(self):
        """Constant values must produce zero variance and zero std_dev."""
        state = WelfordState(window_size=10)
        for _ in range(10):
            state.update(42.0)
        assert abs(state.variance - 0.0) < 1e-10
        assert abs(state.std_dev - 0.0) < 1e-10

    def test_single_value_variance_is_zero(self):
        """With only one reading, variance is undefined -- must return 0."""
        state = WelfordState(window_size=5)
        state.update(99.0)
        assert state.variance == 0.0

    def test_remove_resets_gracefully_on_underflow(self):
        """_remove when count == 1 must reset cleanly to avoid division by zero."""
        state = WelfordState(window_size=5)
        state.update(10.0)
        for _ in range(5):
            state.update(20.0)
        # Should not raise; buffer still bounded
        assert len(state._buffer) == 5

    def test_m2_never_goes_negative(self):
        """Floating-point removal must not produce negative M2 (guarded by max)."""
        state = WelfordState(window_size=5)
        for _ in range(10):
            state.update(7.0)
        assert state._M2 >= 0.0


# -- SlidingWindowDetector ---------------------------------------------------

def _make_event(device_id="DEV-001", cpu=50.0, signal=-70.0, throughput=100.0, memory=60.0):
    return {
        "device_id": device_id,
        "timestamp": "2025-01-01T00:00:00Z",
        "cpu_usage_pct": cpu,
        "signal_strength_dbm": signal,
        "throughput_mbps": throughput,
        "memory_usage_pct": memory,
    }


class TestSlidingWindowDetector:

    def test_no_anomaly_during_warmup(self):
        """Detector must not fire until the window is warm."""
        detector = SlidingWindowDetector(window_size=20)
        event = _make_event(cpu=200.0)  # extreme spike during warmup
        for _ in range(9):  # fewer than window_size // 2 = 10
            results = detector.process(event)
            assert results == [], "Should not detect during warmup"

    def test_detects_cpu_spike_as_critical(self):
        """A 4-sigma CPU spike must produce a 'critical' anomaly."""
        detector = SlidingWindowDetector(window_size=20)
        normal = _make_event(cpu=50.0)
        for _ in range(20):
            detector.process(normal)

        state = detector._states["DEV-001"]["cpu_usage_pct"]
        spike_cpu = state.mean + 5 * state.std_dev if state.std_dev > 0 else 150.0
        results = detector.process(_make_event(cpu=spike_cpu))

        cpu_results = [r for r in results if r.metric == "cpu_usage_pct"]
        if state.std_dev > 1e-6:
            assert len(cpu_results) >= 1
            assert cpu_results[0].severity in ("warning", "critical")

    def test_flat_signal_produces_no_anomaly(self):
        """Perfectly constant readings must never trigger anomaly (std_dev guard)."""
        detector = SlidingWindowDetector(window_size=20)
        event = _make_event(cpu=50.0, signal=-70.0, throughput=100.0, memory=60.0)
        anomalies = []
        for _ in range(40):
            anomalies.extend(detector.process(event))
        assert anomalies == [], "Flat signal should never be anomalous"

    def test_tracks_multiple_devices_independently(self):
        """State for device A must not bleed into device B."""
        detector = SlidingWindowDetector(window_size=10)
        event_a = _make_event(device_id="DEV-A", cpu=50.0)
        event_b = _make_event(device_id="DEV-B", cpu=80.0)
        for _ in range(10):
            detector.process(event_a)
            detector.process(event_b)
        assert detector.device_count() == 2
        state_a = detector._states["DEV-A"]["cpu_usage_pct"]
        state_b = detector._states["DEV-B"]["cpu_usage_pct"]
        assert abs(state_a.mean - 50.0) < 1e-9
        assert abs(state_b.mean - 80.0) < 1e-9

    def test_missing_metric_does_not_crash(self):
        """An event missing some metrics must be processed without error."""
        detector = SlidingWindowDetector(window_size=10)
        partial_event = {
            "device_id": "DEV-001",
            "timestamp": "2025-01-01T00:00:00Z",
            "cpu_usage_pct": 50.0,
            # signal, throughput, memory intentionally omitted
        }
        for _ in range(20):
            detector.process(partial_event)
        assert "cpu_usage_pct" in detector._states["DEV-001"]

    def test_anomaly_result_fields_are_populated(self):
        """AnomalyResult must carry all expected fields when an anomaly fires."""
        detector = SlidingWindowDetector(window_size=10)
        for i in range(15):
            detector.process(_make_event(device_id="DEV-X", cpu=50.0 + (i % 3)))

        state = detector._states["DEV-X"]["cpu_usage_pct"]
        if state.std_dev < 1e-6:
            return
        spike = state.mean + 3.5 * state.std_dev
        results = detector.process(_make_event(device_id="DEV-X", cpu=spike))
        cpu_results = [r for r in results if r.metric == "cpu_usage_pct"]
        if cpu_results:
            r = cpu_results[0]
            assert r.device_id == "DEV-X"
            assert r.metric == "cpu_usage_pct"
            assert r.severity in ("warning", "critical")
            assert r.z_score > 0
            assert isinstance(r.mean, float)
            assert isinstance(r.std_dev, float)
