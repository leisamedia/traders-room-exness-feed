# Exness live chart: setup

The members room "Trade" tab now draws live Exness prices: every instrument your account can trade, searchable and grouped (Forex, Metals, Indices, Energies, Crypto), with 1m to 1D candles and a live Bid / Ask / Spread strip.

The prices come through a small relay server (`server.js`). It holds your Exness API key so the key never appears in the website. Until the relay is live, the Trade tab keeps showing the TradingView chart, so nothing breaks in the meantime.

## 1. Create the Exness API key (about 5 minutes)

1. Log in to your Exness Personal Area and open **Key Management**.
2. Create a new API key. Give it **Trading read access only** (it only needs to read prices) and choose the trading account it belongs to. A demo account works fine for prices.
3. Let Exness generate the key pair. Copy and keep:
   - the **API key** (starts with `exnsk-`)
   - the **private key** (128 characters). It is only shown once.
   - the **trading account number**
   - the **Gateway host** shown in the DNS widget on the Key Management page
4. Don't paste the private key into a chat, an email or the website. It only goes into the host's secret settings in step 2.

Exness guide: https://www.exness-api.com/authentication/api-key-and-host-setup

## 2. Run the relay

Any Node.js 20+ host works (Replit, Render, Railway, a VPS). Upload this folder, then add these as secrets / environment variables:

| Name | Value |
| --- | --- |
| `EXN_API_KEY` | the `exnsk-...` key |
| `EXN_PRIVATE_KEY` | the 128-character private key |
| `EXN_ACCOUNT_ID` | the trading account number |
| `EXN_DISCOVERY_BASE_URL` | the Gateway host from the DNS widget, as `https://...` |
| `ALLOWED_ORIGINS` | your website address, e.g. `https://tradersroomsa.co.za` (comma-separate several) |

Start command: `npm install && npm start`. Opening the relay address in a browser should show `{"ok":true,...}`.

If Key Management lets you set **allowed IPs**, add the host's outgoing IP there for extra safety.

## 3. Point the website at it

In `index.html`, find `exnessFeed:''` in the `CFG` settings block and put the relay address in it, e.g. `exnessFeed:'https://feed.tradersroomsa.co.za'`.

To try it before changing the file, open the site with `?feed=https://your-relay-address` on the end of the URL.

## Notes

- Stocks are left out: Exness's public API doesn't serve stock prices.
- Exness may slow live ticks to about two per second when markets are busy.
- All visitors share one connection to Exness, so the API limits don't grow with traffic.
- Chart times are shown in South African time.
