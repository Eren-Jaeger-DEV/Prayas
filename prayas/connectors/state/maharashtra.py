from prayas.connectors.state.base_state import BaseStateConnector

class MaharashtraConnector(BaseStateConnector):
    def __init__(self):
        super().__init__(
            state_id="maharashtra",
            state_name="Maharashtra",
            base_url="https://mahatenders.gov.in"
        )
