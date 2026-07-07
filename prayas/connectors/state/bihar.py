from prayas.connectors.state.base_state import BaseStateConnector

class BiharConnector(BaseStateConnector):
    def __init__(self):
        super().__init__(
            state_id="bihar",
            state_name="Bihar",
            base_url="https://eprocure.bihar.gov.in"
        )
