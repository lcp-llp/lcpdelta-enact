import json
import os
import httpx
import threading

from datetime import datetime

from lcp_delta.common import constants
from lcp_delta.common.response_objects.usage_info import UsageInfo
from lcp_delta.common.http.retry_policies import DEFAULT_RETRY_POLICY
from lcp_delta.common.http.main_api_routes import MainApiRoutes


class CredentialsHolder:
    def __init__(self, username: str, public_api_key: str):
        self._token_lock = threading.Lock()
        self._auth_headers = {"Content-Type": "application/json", "cache-control": "no-cache"}
        self._credentials_payload = {"Username": username, "ApiKey": public_api_key}
        self.main_api_routes = MainApiRoutes() if os.getenv("ENACT_ENV", "default") == "default" else None
        self.get_bearer_token()

    @property
    def bearer_token(self):
        with self._token_lock:
            return self._bearer_token

    @bearer_token.setter
    def bearer_token(self, value):
        with self._token_lock:
            self._bearer_token = value

    def get_bearer_token(self):
        """
        Gets the bearer token for authentication, based on the username and public API key associated with the instance.
        """
        response = self._post_auth("token")
        self.bearer_token = response.text

    def get_remaining_token_count(self) -> UsageInfo:
        """
        Gets the monthly quota and remaining call count for a particular account, based on the username and public API key associated with the instance.

        Returns:
            `UsageInfo`: An object holding the monthly quota, remaining allowance, and date that monthly usage was last last refreshed.
        """
        response = self._post_auth("usage_v2")
        response_data = json.loads(response.content)

        return UsageInfo(
            response_data["remainingCallsForMonth"],
            response_data["monthlyCallAllowance"],
            datetime.strptime(response_data["dateLastRenewed"], "%Y-%m-%dT%H:%M:%S"),
            response_data["unlimitedUsage"],
        )

    def _post_auth(self, route):
        endpoint = f"{constants.MAIN_BASE_URL}/auth/{route}"
        with httpx.Client(verify=True) as client:
            def post(url):
                return client.post(url, headers=self._auth_headers, json=self._credentials_payload)

            if self.main_api_routes is None:
                return DEFAULT_RETRY_POLICY(post)(endpoint)
            return self.main_api_routes.send(endpoint, post).raise_for_status()
