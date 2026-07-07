from prayas.connectors.state.base_state import BaseStateConnector

class JharkhandConnector(BaseStateConnector):
    def __init__(self):
        super().__init__(
            state_id="jharkhand",
            state_name="Jharkhand",
            base_url="https://jharkhandtenders.gov.in"
        )
