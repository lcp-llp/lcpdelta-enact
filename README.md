# LCPDelta Python Package
The LCPDelta Python package provides streamlined access to data available from the [**Enact**][Enact_Homepage], [**FLEXtrack**][FLEXtrack_Homepage] APIs.

It contains helper methods for requesting data from our API endpoints or subscribing to push groups, all of which are detailed on our [**developer documentation site**][Api_Docs].

### Installation
The Python package requires Python 3.11 or greater, and can be installed via:

```
pip install LCPDelta
```

### Usage

The Enact and FLEXtrack modules can be imported as follows:

```python
from lcp_delta import enact
import lcp_delta.flextrack as flextrack
```

The package requires a username and API key, which will be emailed on signup. Helper objects can then be instantiated as follows:
```python
username = "insert_username_here"
public_api_key = "insert_public_api_key_here"

enact_api_helper = enact.APIHelper(username, public_api_key)
enact_dps_helper = enact.DPSHelper(username, public_api_key)
flextrack_api_helper = flextrack.APIHelper(username, public_api_key)
```

In the default production configuration, Enact starts with Front Door. If it encounters a connection failure or HTTP 502, 503, or 504, the package tries Main API One and then Main API Two for authentication and Main API data queries. Set `ENACT_MAIN_API_PREFERRED_BACKUP=two` before creating the client to reverse the backup order. The client uses a successful backup for 30 seconds before trying Front Door again.

To compare authentication during a suspected outage, install this checkout (`pip install -e .`), set `LCPDELTA_ENACT_USERNAME` and `LCPDELTA_ENACT_API_KEY` in your environment, and run:

```shell
python examples/compare_auth_failover.py --pairs 60 --interval 10
```

The probe pairs the original Front Door-only authentication call with the patched client, alternating which one goes first. It reports HTTP or connection failures, latency, route changes, and pairs where only one side succeeded. `--pairs 0` keeps it running until Ctrl+C and then prints the summary. If Front Door succeeds throughout, the run observed no outage from that machine. The probe prints neither credentials nor tokens.

From here, you can call any of the available helper methods to retrieve data in one call or listen for pushes. The following example makes use of Enact's Series Data endpoint:
```python
from datetime import date

from_date = date(2023,10,1)
to_date = date(2024,10,1)

series_id = "LcpDemandvsGrid"

response = enact_api_helper.get_series_data(
    series_id,
    from_date,
    to_date,
    country_id = "Gb",
    time_zone_id="UTC"
)

print(response.head(5))
```

Check out our [**API guides**][Api_Docs] for detailed instructions on getting started with the API, our [**Recipes page**][Api_Recipes] for example scripts using our Python package, and our [**API reference**][Api_Reference] for details on each specific API endpoint (and corresponding Python package method).

Full documentation of our API and Python package can be found on our [**documentation site**][Api_Docs].

[Api_Docs]: https://api.lcpdelta.com/
[Api_Recipes]: https://api.lcpdelta.com/recipes
[Api_Reference]: https://api.lcpdelta.com/reference
[Enact_Homepage]: https://enact.lcpdelta.com/
[FLEXtrack_Homepage]: https://flextrack.lcpdelta.com/

# Contributing

Check out our [contribution guidelines](CONTRIBUTING.md) and [code of conduct](CODE_OF_CONDUCT.md).
