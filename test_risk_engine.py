from core.risk_engine import RiskEngine, RiskLimits


def main():
    risk = RiskEngine(RiskLimits())

    print("Can trade:", risk.can_open_trade())

    risk.on_position_opened()
    risk.on_position_opened()
    risk.on_position_opened()

    print("Can trade after positions:", risk.can_open_trade())

    risk.on_pnl_update(-30)

    print("Killed:", risk.state.is_killed)
    print("Can trade after loss:", risk.can_open_trade())


if __name__ == "__main__":
    main()