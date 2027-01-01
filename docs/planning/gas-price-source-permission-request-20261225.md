# Draft: National Gas SAP reuse clarification

**Status: sent on 25 December 2026 after owner review and explicit authorization.**
The request was sent to National Gas Operational Liaison. Permission remained pending at the time of this record. Contact details are omitted.

Subject: Permission clarification — SAP daily data and seven-day chart on portfolio dashboard

Hello Operational Liaison team,

I maintain a small public energy data engineering portfolio dashboard at
https://energy.mixidility.com/ and am considering using National Gas's daily
System Average Price (SAP) data through your current Data Item REST API.

The proposed use is a clearly attributed GB Gas panel displaying a short history
of daily SAP observations and a seven-consecutive-day arithmetic moving average.
The underlying SAP would retain its OCM-derived identity and original unit; an
optional GBP/MWh display would be an explicitly labelled conversion from p/kWh.
This would not be described as a TTF price, a futures settlement or a retail tariff.

Your REST API FAQ describes public access, while the portal's data disclaimer
refers to written consent for reproduction. Could you confirm whether this
specific use is permitted, including:

- Automated weekly API retrieval and storage of source payloads and revision
  metadata in a private AWS data lake for reproducibility.
- Public display of a limited daily price history and a derived seven-day average
  on the named dashboard, without selling the data or offering an onward data feed.
- Any required attribution/link, retention limit, rate limit or licence/fee.
- Whether any third-party rights apply to the selected SAP item.
- The current catalogue item, native unit, gas-day boundaries, expected
  publication/finality lag and appropriate method for retrieving revised values.

Gas-price data would not be sent to an external AI model or used for model
training in this proposed first implementation. Any future model use would be
considered separately under the applicable permission.

Please point me to any published permission or licence that already covers this
use, or advise what further confirmation is required.

Thank you.
