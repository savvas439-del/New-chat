const express = require('express'), http = require('http'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const pg = require('pg');
pg.types.setTypeParser(20, Number); // bigint -> number

const CODE = process.env.FAMILY_CODE;
const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL, ssl: { rejectUnauthorized: false } });
const app = express();
app.use(express.json());
const clients = new Map(); // ws -> user id

app.get('/', (q, r) => r.sendFile(path.join(__dirname, 'index.html')));
app.get('/health', (q, r) => r.send('ok'));

function broadcast(obj, allow) {
  const s = JSON.stringify(obj);
  for (const [ws, id] of clients) if (ws.readyState === 1 && (!allow || allow(id))) ws.send(s);
}

app.post('/api/login', async (req, res) => {
  try {
    const name = String(req.body.name || '').trim().slice(0, 30), code = String(req.body.code || '');
    if (!name || !CODE || code !== CODE) return res.status(401).json({ error: 'Неверное имя или код' });
    let r = await pool.query('select id, token from users where lower(name)=lower($1)', [name]);
    if (!r.rows.length) {
      r = await pool.query('insert into users(name, token) values($1,$2) returning id, token', [name, crypto.randomBytes(24).toString('hex')]);
      broadcast({ type: 'user', u: { id: r.rows[0].id, name } });
    }
    res.json({ token: r.rows[0].token });
  } catch (e) { console.error(e); res.status(500).json({ error: 'Ошибка сервера' }); }
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 600 * 1024 });

wss.on('connection', async (ws, req) => {
  try {
    const token = new URL(req.url, 'http://x').searchParams.get('t') || '';
    const u = (await pool.query('select id, name from users where token=$1', [token])).rows[0];
    if (!u) return ws.close(4001);
    clients.set(ws, u.id); ws.alive = true;
    ws.on('pong', () => { ws.alive = true; });
    ws.on('close', () => clients.delete(ws));
    const users = (await pool.query('select id, name from users order by id')).rows;
    const msgs = (await pool.query(
      `select * from (select id, from_id f, to_id t, text, img, ts from messages
        where to_id is null or from_id=$1 or to_id=$1 order by ts desc limit 300) x order by ts`, [u.id])).rows;
    ws.send(JSON.stringify({ type: 'init', me: u.id, users, msgs }));
    ws.on('message', async raw => {
      try {
        const d = JSON.parse(raw);
        const text = String(d.text || '').slice(0, 2000);
        const img = typeof d.img === 'string' && d.img.startsWith('data:image/') && d.img.length < 450000 ? d.img : null;
        const to = d.to === null || d.to === undefined ? null : Number(d.to);
        if (!text && !img) return;
        if (to !== null && !(await pool.query('select 1 from users where id=$1', [to])).rows.length) return;
        const ts = Date.now();
        const r = await pool.query('insert into messages(from_id,to_id,text,img,ts) values($1,$2,$3,$4,$5) returning id', [u.id, to, text, img, ts]);
        const m = { id: r.rows[0].id, f: u.id, t: to, text, img, ts };
        broadcast({ type: 'msg', m }, id => to === null || id === u.id || id === to);
      } catch (e) { console.error(e); }
    });
  } catch (e) { console.error(e); ws.close(); }
});

setInterval(() => {
  for (const ws of clients.keys()) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); }
}, 30000);

(async () => {
  await pool.query(`create table if not exists users(id serial primary key, name text not null, token text unique not null);
    create table if not exists messages(id serial primary key, from_id int not null, to_id int, text text, img text, ts bigint not null);
    create index if not exists messages_ts on messages(ts);`);
  server.listen(process.env.PORT || 3000, () => console.log('ok'));
})();