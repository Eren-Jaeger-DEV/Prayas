from prayas.connectors.state.base_state import BaseStateConnector

class UpConnector(BaseStateConnector):
    def __init__(self):
        super().__init__(
            state_id="up",
            state_name="Uttar Pradesh",
            base_url="https://etender.up.nic.in"
        )
