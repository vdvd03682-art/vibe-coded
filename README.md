# 2b2t Queue Proxy

## Tutorial

### Prerequisites
- Node.js (v14+)
- Git
- Optional: Discord webhook (if you want notifications)

### Setup
1. Clone the repository (already done).
2. Install dependencies:
   ```sh
   npm install
   ```
3. Configure `config.json`:
   - Set `username`, `targetHost`, `targetPort`, `localPort`.
   - Leave `discordWebhook` empty if you don't want notifications.

### Run the Proxy
```sh
node server.js
```
The dashboard will be available at <http://localhost:3001/>.

### Using the Dashboard
- Open the URL in a browser.
- The UI will show real‑time queue statistics.
- Use the **Discord status ping** button to send a test notification (if webhook configured).

### Common Issues
- **WebSocket connection errors** – ensure the server is running and the port is not blocked.
- **Cookie request errors** – see `server.js` for the error handling logic.

Feel free to explore the code and customize it for your needs!
