// Where the data comes from: straight from the engine on this PC
// (ws://localhost:8765/ws, no added delay), or through Firebase anywhere else.

const FIREBASE_SDK = "https://www.gstatic.com/firebasejs/11.0.2";
// Raised when an older page would do something wrong against this engine
// (webscan/local_server.py PAGE_VERSION): 1 = shares the bell settings.
const PAGE_VERSION = 1;

export function pickTransport(store) {
  const want = new URLSearchParams(location.search).get("src");
  const local = ["localhost", "127.0.0.1", "[::1]"].includes(location.hostname);
  if (want === "firebase" || (!local && want !== "local")) return new FirebaseTransport(store);
  return new LocalTransport(store);
}

class Base {
  constructor(store) {
    this.store = store;
    this.connected = false;
    this.stateFns = new Set();
    // A bell menu's new settings (panel -> settings) not yet handed to the engine,
    // which shares them with every page (webscan/sounds.py); sent on (re)connect.
    this.soundsOut = new Map();
  }
  shareSounds(panel, settings) {
    this.soundsOut.set(panel, settings);
    this.sendSounds();
  }
  onState(fn) { this.stateFns.add(fn); fn(this.connected); }
  setConnected(v) {
    if (v === this.connected) return;
    this.connected = v;
    for (const fn of this.stateFns) fn(v);
  }
}

export class LocalTransport extends Base {
  constructor(store) {
    super(store);
    this.quote = "";
    this.chart = null;               // the Chart panel's {s, i} (webscan/charts.py)
    this.wait = 500;
  }
  start() {
    const ws = new WebSocket(`ws://${location.host}/ws`);
    this.ws = ws;
    ws.onopen = () => {
      this.wait = 500;
      this.setConnected(true);
      // First: this code's version. The engine holds alerts back from a page that
      // doesn't say it (one opened before an update, which would chime by its own
      // settings) until it's reloaded (webscan/local_server.py).
      ws.send(JSON.stringify({ t: "hi", v: PAGE_VERSION }));
      if (this.quote) ws.send(JSON.stringify({ t: "q", s: this.quote }));
      if (this.chart) ws.send(JSON.stringify({ t: "c", ...this.chart }));
      this.sendSounds();
    };
    ws.onmessage = (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.t === "s") this.store.load(msg.d);
      else if (msg.t === "p") for (const [path, value] of Object.entries(msg.d)) this.store.apply(path, value);
    };
    ws.onclose = () => {
      this.setConnected(false);
      setTimeout(() => this.start(), this.wait);
      this.wait = Math.min(this.wait * 2, 5000);
    };
  }
  requestQuote(sym) {
    this.quote = sym || "";
    if (this.ws && this.ws.readyState === WebSocket.OPEN) this.ws.send(JSON.stringify({ t: "q", s: this.quote }));
  }
  // The Chart panel's stock and interval ("" for none): the engine sends its bars at charts/<id>.
  requestChart(sym, interval) {
    this.chart = sym ? { s: sym, i: interval } : null;
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify({ t: "c", ...(this.chart || { s: "", i: "" }) }));
    }
  }
  sendSounds() {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    for (const [id, d] of this.soundsOut) this.ws.send(JSON.stringify({ t: "b", id, d }));
    this.soundsOut.clear();
  }
}

export class FirebaseTransport extends Base {
  constructor(store) {
    super(store);
    this.quote = "";
    this.quoteOff = null;
    this.chart = null;               // the Chart panel's [symbol, interval, id]
    this.chartOffs = [];
    this.clientId = sessionStorage.getItem("momo-client") ||
      Math.random().toString(36).slice(2, 12);
    sessionStorage.setItem("momo-client", this.clientId);
  }

  async start() {
    let config;
    try {
      ({ firebaseConfig: config } = await import("./firebase-config.js"));
    } catch (err) {
      config = null;
    }
    if (!config || !config.apiKey) {
      this.showSignin("Firebase isn't set up yet: fill in web/js/firebase-config.js.", false);
      return;
    }
    const [{ initializeApp }, auth, db] = await Promise.all([
      import(`${FIREBASE_SDK}/firebase-app.js`),
      import(`${FIREBASE_SDK}/firebase-auth.js`),
      import(`${FIREBASE_SDK}/firebase-database.js`),
    ]);
    this.fb = { auth, db };
    const app = initializeApp(config);
    this.auth = auth.getAuth(app);
    this.db = db.getDatabase(app);
    document.getElementById("signin-button").onclick = () =>
      auth.signInWithPopup(this.auth, new auth.GoogleAuthProvider()).catch((err) =>
        this.showSignin(`Sign-in failed: ${err.code || err.message}`, true));
    auth.onAuthStateChanged(this.auth, (user) => {
      if (user) {
        document.getElementById("signin").hidden = true;
        this.attach();
      } else {
        this.detach();
        this.showSignin("Sign in to see the scanners.", true);
      }
    });
  }

  showSignin(note, canSignIn) {
    const box = document.getElementById("signin");
    box.hidden = false;
    document.getElementById("signin-note").textContent = note;
    document.getElementById("signin-button").hidden = !canSignIn;
  }

  denied(err) {
    console.warn("firebase", err);
    this.showSignin("This Google account can't read the scanner. Add it to allowed_emails in " +
      "~/.scalpfeed/webscan.json and restart the engine.", false);
    const btn = document.getElementById("signin-button");
    btn.hidden = false;
    btn.textContent = "Use another account";
    btn.onclick = () => this.fb.auth.signOut(this.auth);
  }

  attach() {
    const { ref, onValue, onChildAdded, onChildChanged, onChildRemoved, query, limitToLast, orderByChild } = this.fb.db;
    const offs = [];
    const fail = (err) => this.denied(err);
    offs.push(onValue(ref(this.db, ".info/connected"), (s) => this.setConnected(!!s.val())));
    for (const key of ["status", "day"]) {
      offs.push(onValue(ref(this.db, key), (s) => this.store.apply(key, s.val()), fail));
    }
    const children = (key, q, onFail = fail) => {
      const put = (s) => this.store.apply(`${key}/${s.key}`, s.val());
      offs.push(onChildAdded(q, put, onFail));
      offs.push(onChildChanged(q, put, onFail));
      offs.push(onChildRemoved(q, (s) => this.store.apply(`${key}/${s.key}`, null), onFail));
    };
    children("gainers", ref(this.db, "gainers"));
    children("hod", query(ref(this.db, "hod"), limitToLast(400)));
    children("ru", query(ref(this.db, "ru"), limitToLast(400)));
    // The News Room fails softly: until the database rules that share it are
    // deployed, the panel says so and the rest of the page carries on.
    let newsNoted = false;
    const newsFail = (err) => {
      if (newsNoted) return;
      newsNoted = true;
      console.warn("news room", err);
      this.store.apply("newsDenied", 1);
    };
    children("news", query(ref(this.db, "news"), orderByChild("ms"), limitToLast(400)), newsFail);
    children("newsSrc", ref(this.db, "newsSrc"), newsFail);
    // The Halts panel too, until its rule is deployed.
    let haltsNoted = false;
    children("halts", ref(this.db, "halts"), (err) => {
      if (haltsNoted) return;
      haltsNoted = true;
      console.warn("halts", err);
      this.store.apply("haltsDenied", 1);
    });
    // The shared bell settings, likewise: until their rule is deployed, each bell
    // menu keeps this browser's own settings.
    offs.push(onValue(ref(this.db, "sounds"), (s) => this.store.apply("sounds", s.val()),
      (err) => console.warn("sounds", err)));
    // Each session's Top Gainers as it closed (Top Gainers' session choice), likewise.
    offs.push(onValue(ref(this.db, "sessions"), (s) => this.store.apply("sessions", s.val()),
      (err) => console.warn("sessions", err)));
    this.offs = offs;
    if (this.quote) this.requestQuote(this.quote);
    if (this.chart) this.requestChart(...this.chart);
    this.sendSounds();
  }

  sendSounds() {
    if (!this.db || !this.auth || !this.auth.currentUser) return;
    const { ref, set } = this.fb.db;
    for (const [panel, d] of this.soundsOut) {
      set(ref(this.db, `requests/sounds/${panel}`), d).catch((err) => console.warn("bell settings", err));
    }
    this.soundsOut.clear();
  }

  detach() {
    for (const off of this.offs || []) off();
    this.offs = [];
    if (this.quoteOff) this.quoteOff();
    this.quoteOff = null;
    for (const off of this.chartOffs) off();
    this.chartOffs = [];
  }

  // The Chart panel's stock: asked at requests/chart/<client> as "NBY 1m", its bars read
  // from charts/<id> child by child (the bars, then each changed bar, webscan/charts.py).
  requestChart(sym, interval, id) {
    this.chart = sym ? [sym, interval, id] : null;
    if (!this.db || !this.auth || !this.auth.currentUser) return;
    const { ref, set, onDisconnect, onChildAdded, onChildChanged, onChildRemoved } = this.fb.db;
    const mine = ref(this.db, `requests/chart/${this.clientId}`);
    if (sym) {
      set(mine, `${sym} ${interval}`).catch((err) => console.warn("chart request", err));
      onDisconnect(mine).remove();
    } else {
      set(mine, null).catch(() => {});
    }
    for (const off of this.chartOffs) off();
    this.chartOffs = [];
    if (!sym) return;
    const node = ref(this.db, `charts/${id}`);
    const put = (s) => this.store.apply(`charts/${id}/${s.key}`, s.val());
    const fail = (err) => console.warn("chart", err);
    this.chartOffs.push(onChildAdded(node, put, fail), onChildChanged(node, put, fail),
      onChildRemoved(node, (s) => this.store.apply(`charts/${id}/${s.key}`, null), fail));
  }

  requestQuote(sym) {
    this.quote = sym || "";
    if (!this.db || !this.auth || !this.auth.currentUser) return;
    const { ref, set, onValue, onDisconnect } = this.fb.db;
    const mine = ref(this.db, `requests/quote/${this.clientId}`);
    if (this.quote) {
      set(mine, this.quote).catch((err) => console.warn("quote request", err));
      onDisconnect(mine).remove();
    } else {
      set(mine, null).catch(() => {});
    }
    if (this.quoteOff) this.quoteOff();
    this.quoteOff = null;
    if (this.quote) {
      const sym = this.quote;
      this.quoteOff = onValue(ref(this.db, `quotes/${sym}`), (s) => this.store.apply(`quotes/${sym}`, s.val()));
    }
  }
}
