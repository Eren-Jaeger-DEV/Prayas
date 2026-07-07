from prayas.connectors.state.base_state import BaseStateConnector

class PunjabConnector(BaseStateConnector):
    def __init__(self):
        super().__init__(
            state_id="punjab",
            state_name="Punjab",
            base_url="https://eproc.punjab.gov.in"
        )
