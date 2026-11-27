const http = require('http');
const { WebSocketServer } = require('ws');
const { Pool } = require('pg');

const port = process.env.PORT || 8080;
const ALLOWED_PROJECT_URL = process.env.ALLOWED_PROJECT_URL || "https://studio.penguinmod.com";
const CAN_EDIT_PROJECT = process.env.CAN_EDIT_PROJECT === 'true';

// Initialize direct PostgreSQL connection pool
const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: process.env.DATABASE_URL && process.env.DATABASE_URL.includes('localhost') ? false : { rejectUnauthorized: false }
});

// Automatically create the datastore table if it doesn't exist on boot
pool.query(`
    CREATE TABLE IF NOT EXISTS player_datastore (
        id SERIAL PRIMARY KEY,
        player_name TEXT NOT NULL,
        data_name TEXT NOT NULL,
        data_value TEXT,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
        CONSTRAINT unique_player_data UNIQUE (player_name, data_name)
    )
`).catch(err => console.error("Table initialization error:", err));

const server = http.createServer((req, res) => {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('Web Penguin PostgreSQL Relay Active');
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 16 * 1024 });

// WebPenguin Security: Strict Origin and Referer validation during handshake
server.on('upgrade', (request, socket, head) => {
    const origin = request.headers.origin || "";
    const referer = request.headers.referer || "";
    const fullSource = referer || origin;

    const isFromProject = fullSource.includes(ALLOWED_PROJECT_URL);
    const isFromEditor = origin.includes("studio.penguinmod.com") || fullSource.includes("editor.html");

    if (!isFromProject && !isFromEditor) {
        console.warn(`Blocked connection from unauthorized origin: ${fullSource}`);
        socket.write('HTTP/1.1 403 Forbidden\r\n\r\n');
        socket.destroy();
        return;
    }

    wss.handleUpgrade(request, socket, head, (ws) => {
        wss.emit('connection', ws, request);
    });
});

wss.on('connection', (ws) => {
    console.log(`Client connected securely. CAN_EDIT_PROJECT: ${CAN_EDIT_PROJECT}`);
    let clientUsername = "Guest";

    ws.send(JSON.stringify({ type: 'dbConnected' }));

    ws.on('message', async (rawData) => {
        try {
            const msg = JSON.parse(rawData.toString());
            if (!msg || typeof msg.type !== 'string') return;

            if (msg.type === 'connectDB') {
                clientUsername = String(msg.username || "Guest").trim();
                ws.send(JSON.stringify({ type: 'dbConnected' }));
            }

            else if (msg.type === 'saveData') {
                if (!CAN_EDIT_PROJECT) {
                    ws.send(JSON.stringify({ type: 'securityError', error: 'Project editing/saving is currently disabled by server configuration.' }));
                    return;
                }

                const targetPlayer = String(msg.player || "").trim().substring(0, 30);
                const dataName = String(msg.name || "").trim().zIndex || String(msg.name || "").trim().substring(0, 30);
                const dataValue = String(msg.value !== undefined ? msg.value : "").substring(0, 200);

                if (!targetPlayer || !dataName) return;

                const query = `
                    INSERT INTO player_datastore (player_name, data_name, data_value, updated_at)
                    VALUES ($1, $2, $3, NOW())
                    ON CONFLICT (player_name, data_name)
                    DO UPDATE SET data_value = EXCLUDED.data_value, updated_at = NOW()
                `;

                await pool.query(query, [targetPlayer, dataName, dataValue]);

                ws.send(JSON.stringify({
                    type: 'dataLoaded',
                    player: targetPlayer,
                    name: dataName,
                    value: dataValue
                }));
            }

            else if (msg.type === 'getData') {
                const targetPlayer = String(msg.player || "").trim().substring(0, 30);
                const dataName = String(msg.name || "").trim().substring(0, 30);

                if (!targetPlayer || !dataName) return;

                const query = `SELECT data_value FROM player_datastore WHERE player_name = $1 AND data_name = $2`;
                const result = await pool.query(query, [targetPlayer, dataName]);

                const resultValue = result.rows.length > 0 ? result.rows[0].data_value : "";

                ws.send(JSON.stringify({
                    type: 'dataLoaded',
                    requestId: msg.requestId,
                    player: targetPlayer,
                    name: dataName,
                    value: resultValue
                }));
            }
        } catch (err) {
            console.error("Database or message processing error:", err.message);
            ws.send(JSON.stringify({ type: 'dbError', error: err.message }));
        }
    });

    ws.on('close', () => {
        console.log("Client disconnected.");
    });
});

server.listen(port, () => {
    console.log(`PostgreSQL Datastore Relay running on port ${port}`);
});
