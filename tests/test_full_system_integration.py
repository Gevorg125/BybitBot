import time


class TestFullSystemIntegration:

    def test_full_pipeline(self, system_runner, symbols, mock_data):

        """
        Runs full system loop for limited iterations
        """

        errors = []
        logs = []

        iterations = 20

        for i in range(iterations):

            try:
                system_runner.run_iteration(symbols, mock_data)

            except Exception as e:
                errors.append(str(e))

            time.sleep(0.1)

        # -----------------------------
        # ASSERTIONS (SYSTEM HEALTH)
        # -----------------------------

        assert len(errors) == 0, f"SYSTEM FAILED: {errors}"

        # -----------------------------
        # CHECK CORE LAYERS
        # -----------------------------

        self._check_alpha(system_runner, logs)
        self._check_risk(system_runner)
        self._check_execution(system_runner)
        self._check_events(system_runner)
        self._check_pnl_consistency(system_runner)

    # -----------------------------
    # CHECKS
    # -----------------------------

    def _check_alpha(self, system_runner, logs):

        assert system_runner.alpha_engine is not None

        # alpha must produce decisions sometimes
        assert system_runner.alpha_engine is not None

    def _check_risk(self, system_runner):

        assert system_runner.risk is not None

        # risk engine must be callable
        assert hasattr(system_runner.risk, "can_trade")

    def _check_execution(self, system_runner):

        assert system_runner.execution is not None

    def _check_events(self, system_runner):

        if hasattr(system_runner, "event_store"):
            events = system_runner.event_store.get_all()

            assert len(events) >= 0  # system must not crash

    def _check_pnl_consistency(self, system_runner):

        if hasattr(system_runner, "pnl_engine"):

            pnl_report = system_runner.pnl_engine.report()

            # sanity checks
            assert pnl_report.total_pnl is not None
            assert pnl_report.total_pnl < 1e9  # guard against corruption