/* =========================================================
   Mi día a día · sincronización con tu servidor (alpha)
   - Los datos siguen viviendo en este dispositivo (IndexedDB).
   - Si el dispositivo está vinculado, cada cambio se apunta en
     una cola y se manda a alpha; los cambios de los otros
     dispositivos se recogen al abrir, al volver a la app, al
     recuperar la conexión y cada 5 minutos.
   - Regla: gana la versión más reciente (updatedAt) y, si
     empatan, la del dispositivo con identificador mayor.
     Los borrados se guardan como "lápidas".
   - Sin vincular no hace nada salvo anotar la fecha de cada
     cambio (para saber qué es más nuevo cuando se vincule).
   ========================================================= */
(function () {
  'use strict';
  if (window.MDDSync) return;

  const DBN = 'mdd-sync', SEP = '\t';
  const MAX_LOTE = 12 * 1024 * 1024;      // por petición (antes de comprimir)
  const MAX_ITEM = 45 * 1024 * 1024;      // un registro más grande no cabe en el límite de 50 MB
  const CADA = 5 * 60 * 1000;
  const K = (c, id) => c + SEP + id;

  const E = {
    db: null, dev: null, cfg: null, listo: null, adaptadores: [],
    estado: 'off', error: '', npend: 0, ultimo: 0, grandes: 0,
    corriendo: null, otra: false, temporizador: null, lastU: 0,
    cola: Promise.resolve(), sucio: new Set(), oyentes: new Set(), vistos: null,
  };

  /* ---------- base de datos propia de la sincronización ---------- */
  function abrir() {
    return new Promise(res => {
      let r; try { r = indexedDB.open(DBN, 1); } catch (e) { return res(null); }
      r.onupgradeneeded = () => { const d = r.result; d.createObjectStore('meta'); d.createObjectStore('pend'); d.createObjectStore('ver'); };
      r.onsuccess = () => { const d = r.result; d.onversionchange = () => d.close(); res(d); };
      r.onerror = () => res(null); r.onblocked = () => res(null);
    });
  }
  function op(store, mode, fn) {
    return new Promise((res, rej) => {
      if (!E.db) return res(undefined);
      let t; try { t = E.db.transaction(store, mode); } catch (e) { return rej(e); }
      const s = t.objectStore(store); let out; const r = fn(s);
      if (r) r.onsuccess = () => { out = r.result; };
      t.oncomplete = () => res(out); t.onerror = () => rej(t.error); t.onabort = () => rej(t.error);
    });
  }
  const mget = k => op('meta', 'readonly', s => s.get(k));
  const mset = (k, v) => op('meta', 'readwrite', s => s.put(v, k));
  const mdel = k => op('meta', 'readwrite', s => s.delete(k));
  const vget = k => op('ver', 'readonly', s => s.get(k));
  const vput = v => op('ver', 'readwrite', s => s.put(v, K(v.c, v.id)));
  const pget = k => op('pend', 'readonly', s => s.get(k));
  const pput = p => op('pend', 'readwrite', s => s.put(p, K(p.c, p.id)));
  const pdel = k => op('pend', 'readwrite', s => s.delete(k));
  const pall = () => op('pend', 'readonly', s => s.getAll()).then(a => a || []);
  const vall = () => op('ver', 'readonly', s => s.getAll()).then(a => a || []);

  /* ---------- binarios <-> JSON (Trabajo guarda ArrayBuffer/Uint8Array) ---------- */
  function b64(u8) { let s = ''; for (let i = 0; i < u8.length; i += 0x8000) s += String.fromCharCode.apply(null, u8.subarray(i, i + 0x8000)); return btoa(s); }
  function unb64(s) { const bin = atob(s); const u = new Uint8Array(bin.length); for (let i = 0; i < bin.length; i++) u[i] = bin.charCodeAt(i); return u; }
  function codificar(v) {
    if (v === null || typeof v !== 'object') return v;
    if (v instanceof ArrayBuffer) return { $mddab: b64(new Uint8Array(v)) };
    if (ArrayBuffer.isView(v)) return { $mddu8: b64(new Uint8Array(v.buffer, v.byteOffset, v.byteLength)) };
    if (typeof Blob !== 'undefined' && v instanceof Blob) throw new Error('blob');
    if (typeof CryptoKey !== 'undefined' && v instanceof CryptoKey) throw new Error('clave');
    if (Array.isArray(v)) return v.map(codificar);
    const o = {}; for (const k of Object.keys(v)) o[k] = codificar(v[k]); return o;
  }
  function decodificar(v) {
    if (v === null || typeof v !== 'object') return v;
    if (Array.isArray(v)) return v.map(decodificar);
    if (typeof v.$mddab === 'string' && Object.keys(v).length === 1) return unb64(v.$mddab).buffer;
    if (typeof v.$mddu8 === 'string' && Object.keys(v).length === 1) return unb64(v.$mddu8);
    const o = {}; for (const k of Object.keys(v)) o[k] = decodificar(v[k]); return o;
  }

  /* ---------- utilidades ---------- */
  function ahora() { let u = Date.now(); if (u <= E.lastU) u = E.lastU + 1; E.lastU = u; return u; }
  const adaptador = c => E.adaptadores.find(a => a.colecciones.includes(c));
  const colecciones = () => E.adaptadores.flatMap(a => a.colecciones).sort();
  const masNuevo = (u1, d1, u2, d2) => u1 > u2 || (u1 === u2 && d1 > d2);
  function enCola(fn) { const p = E.cola.then(fn); E.cola = p.catch(e => console.warn('sync', e)); return p; }
  function avisar() { for (const f of E.oyentes) { try { f(info()); } catch (e) { } } }
  function info() { return { vinculado: !!E.cfg, url: E.cfg ? E.cfg.url : '', estado: E.estado, error: E.error, pendientes: E.npend, ultimo: E.ultimo, grandes: E.grandes, deviceId: E.dev }; }
  async function contar() {
    const cols = colecciones(); const n = (await pall()).filter(p => cols.includes(p.c)).length;
    if (n !== E.npend) { E.npend = n; avisar(); }
    return n;
  }
  function normalizarURL(u) {
    u = String(u || '').trim().replace(/\s+/g, '');
    if (!u) return '';
    if (!/^https?:\/\//i.test(u)) u = 'https://' + u;
    return u.replace(/\/+$/, '').replace(/\/api$/, '');
  }

  /* ---------- red ---------- */
  class FalloSync extends Error { constructor(tipo, msg) { super(msg || tipo); this.tipo = tipo; } }
  async function gzip(texto) {
    if (typeof CompressionStream === 'undefined' || texto.length < 4096) return null;
    try { return await new Response(new Blob([texto]).stream().pipeThrough(new CompressionStream('gzip'))).blob(); } catch (e) { return null; }
  }
  async function pedir(cfg, metodo, ruta, cuerpo) {
    const h = {};
    if (cfg.token) h.Authorization = 'Bearer ' + cfg.token;
    let body;
    if (cuerpo !== undefined) {
      h['Content-Type'] = 'application/json';
      const z = await gzip(cuerpo);
      if (z) { body = z; h['Content-Encoding'] = 'gzip'; } else body = cuerpo;
    }
    const ac = new AbortController(); const tm = setTimeout(() => ac.abort(), 180000);
    let r;
    try { r = await fetch(cfg.url + ruta, { method: metodo, headers: h, body, cache: 'no-store', mode: 'cors', credentials: 'omit', signal: ac.signal }); }
    catch (e) { throw new FalloSync('red', 'No se llega a alpha'); }
    finally { clearTimeout(tm); }
    let j = null; try { j = await r.json(); } catch (e) { }
    if (r.status === 401) throw new FalloSync('clave', 'La clave no es correcta');
    if (r.status === 413) throw new FalloSync('grande', 'Demasiado grande para mandarlo de una vez');
    if (!r.ok || !j || !j.ok) throw new FalloSync('servidor', (j && j.error) || ('alpha ha respondido ' + r.status));
    return j;
  }

  /* ---------- cambios locales ---------- */
  // Lo llama la app justo después de guardar o borrar algo en este dispositivo.
  function marcar(c, id, borrado) {
    if (c == null || id == null) return;
    id = String(id); const k = K(c, id);
    E.sucio.add(k);
    enCola(async () => {
      await E.listo;
      try {
        const a = adaptador(c);
        if (!a || (a.rastrear && !a.rastrear(c, id, !!borrado))) return;
        const u = ahora();
        await vput({ c, id, u, d: E.dev, del: !!borrado });
        if (E.cfg) { await pput({ c, id, u }); }
      } finally { E.sucio.delete(k); }
      if (E.cfg) { contar(); programar(1500); }
    });
  }
  // Para "vaciar" un almacén: todo lo que se conocía de esa colección pasa a borrado.
  function marcarTodoBorrado(c) {
    enCola(async () => {
      await E.listo;
      const vs = (await vall()).filter(v => v.c === c && !v.del);
      for (const v of vs) {
        const a = adaptador(c); if (a && a.rastrear && !a.rastrear(c, v.id, true)) continue;
        const u = ahora(); await vput({ c, id: v.id, u, d: E.dev, del: true });
        if (E.cfg) await pput({ c, id: v.id, u });
      }
      if (E.cfg) { contar(); programar(1500); }
    });
  }

  /* ---------- envío ---------- */
  async function enviar() {
    const cols = colecciones();
    const pend = (await pall()).filter(p => cols.includes(p.c));
    let lote = [], trozos = [], tam = 0, grandes = 0;
    const mandar = async () => {
      if (!lote.length) return;
      const r = await pedir(E.cfg, 'POST', '/api/cambios', '{"cambios":[' + trozos.join(',') + ']}');
      for (const it of lote) {
        const k = K(it.coleccion, it.id); const p = await pget(k);
        if (p && p.u === it.updatedAt) await pdel(k);   // si se ha vuelto a cambiar mientras, sigue pendiente
      }
      void r; lote = []; trozos = []; tam = 0;
    };
    for (const p of pend) {
      const k = K(p.c, p.id); const v = await vget(k); const a = adaptador(p.c);
      if (!v || !a) { await pdel(k); continue; }
      if (a.puedeEnviar && !(await a.puedeEnviar(p.c, p.id, v))) { await pdel(k); continue; }
      let datos = null;
      if (!v.del) {
        try { datos = await a.leer(p.c, p.id); } catch (e) { datos = undefined; }
        if (datos === undefined) { await pdel(k); continue; }   // ya no existe aquí y no hubo borrado: no se manda nada
        try { datos = codificar(datos); } catch (e) { console.warn('No se puede sincronizar', k, e); await pdel(k); continue; }
      }
      const s = JSON.stringify({ coleccion: p.c, id: p.id, updatedAt: v.u, deviceId: v.d, borrado: !!v.del, datos: v.del ? null : datos });
      if (s.length > MAX_ITEM) { grandes++; continue; }
      if (lote.length && tam + s.length > MAX_LOTE) await mandar();
      lote.push({ coleccion: p.c, id: p.id, updatedAt: v.u }); trozos.push(s); tam += s.length;
    }
    await mandar();
    E.grandes = grandes;
  }

  /* ---------- recogida ---------- */
  async function recibir(x, forzar) {
    const a = adaptador(x.coleccion); if (!a) return false;
    const k = K(x.coleccion, x.id);
    if (E.vistos) E.vistos.set(k, x);
    if (E.sucio.has(k)) return false;                 // se acaba de cambiar aquí: lo nuestro es más nuevo
    const v = await vget(k);
    if (v && v.u === x.updatedAt && v.d === x.deviceId) return false;      // ya lo tenemos
    if (!forzar && v && masNuevo(v.u, v.d, x.updatedAt, x.deviceId)) return false;
    let datos = null;
    if (!x.borrado) { try { datos = decodificar(x.datos); } catch (e) { return false; } }
    let ok;
    try { ok = await a.aplicar(x.coleccion, x.id, datos, !!x.borrado); } catch (e) { console.warn('sync aplicar', k, e); return false; }
    if (ok === false) return false;
    if (E.sucio.has(k)) return false;
    await vput({ c: x.coleccion, id: x.id, u: x.updatedAt, d: x.deviceId, del: !!x.borrado });
    await pdel(k);
    return true;
  }
  async function recoger(forzar) {
    const cols = colecciones(); const ck = 'cursor:' + cols.join(',');
    let desde = (await mget(ck)) || 0, mas = true; const hechos = [];
    while (mas) {
      const r = await pedir(E.cfg, 'GET', '/api/cambios?desde=' + desde + '&col=' + encodeURIComponent(cols.join(',')));
      for (const x of r.cambios || []) {
        if (await enCola(() => recibir(x, forzar))) hechos.push({ c: x.coleccion, id: x.id, borrado: !!x.borrado });
      }
      desde = r.hasta; mas = !!r.mas; await mset(ck, desde);
    }
    if (hechos.length) await despuesDe(hechos);
    return hechos.length;
  }
  async function despuesDe(hechos) {
    for (const a of E.adaptadores) {
      const mios = hechos.filter(h => a.colecciones.includes(h.c));
      if (mios.length && a.despues) { try { await a.despues(mios); } catch (e) { console.warn('sync despues', e); } }
    }
  }

  /* ---------- formato anterior ----------
     Antes cada apartado viajaba entero como un registro de la colección "kv".
     Ahora cada elemento es un registro propio ("kv:<clave>"). Esto convierte lo
     que haya en alpha con el formato anterior, sin perder nada: cada elemento
     hereda la fecha del apartado y gana el más reciente. Se hace una vez. */
  async function importarLegado(a) {
    const L = a.legado; if (!L || !E.cfg || (await mget('legado:' + L.coleccion))) return 0;
    let desde = 0, mas = true; const hechos = [];
    while (mas) {
      const r = await pedir(E.cfg, 'GET', '/api/cambios?desde=' + desde + '&col=' + encodeURIComponent(L.coleccion));
      for (const x of r.cambios || []) {
        if (x.borrado) continue;
        let nuevos = []; try { nuevos = L.convertir(x) || []; } catch (e) { console.warn('legado', e); }
        for (const n of nuevos) {
          if (await enCola(() => recibir(n, false))) {
            hechos.push({ c: n.coleccion, id: n.id, borrado: false });
            await pput({ c: n.coleccion, id: n.id, u: n.updatedAt });   // que también llegue a alpha con el formato nuevo
          }
        }
      }
      desde = r.hasta; mas = !!r.mas;
    }
    await mset('legado:' + L.coleccion, Date.now());
    if (hechos.length) await despuesDe(hechos);
    return hechos.length;
  }
  // Los registros nuevos heredan la fecha (y el dispositivo) del registro antiguo del que salen
  function heredarVersion(cVieja, idViejo, cNueva, ids) {
    return enCola(async () => {
      await E.listo;
      const old = await vget(K(cVieja, idViejo));
      for (const id of ids) {
        const k = K(cNueva, String(id)); if (await vget(k)) continue;
        const v = { c: cNueva, id: String(id), u: old ? old.u : 1, d: old ? old.d : E.dev, del: false };
        await vput(v);
        if (E.cfg && old) await pput({ c: cNueva, id: v.id, u: v.u });
      }
    });
  }
  // Ejecuta fn una sola vez en este dispositivo (se recuerda en la base de la sincronización)
  async function unaVez(nombre, fn) {
    await E.listo; if (!E.db) return;
    if (await mget('hecho:' + nombre)) return;
    await fn(); await mset('hecho:' + nombre, Date.now());
  }

  /* ---------- ciclo ---------- */
  function programar(ms) { clearTimeout(E.temporizador); E.temporizador = setTimeout(() => sincronizar(), ms); }
  function sincronizar() {
    if (!E.cfg) return Promise.resolve(info());
    if (E.corriendo) { E.otra = true; return E.corriendo; }
    E.corriendo = (async () => {
      await E.listo; if (!E.cfg) return info();
      E.estado = 'sync'; avisar();
      try {
        await E.cola;
        for (const a of E.adaptadores) await importarLegado(a);
        await enviar();
        await recoger(false);
        if (await contar()) await enviar();
        E.ultimo = Date.now(); E.error = '';
        await mset('ultimo', E.ultimo);
        E.estado = (await contar()) ? 'pend' : 'ok';
      } catch (e) {
        E.estado = e && e.tipo === 'red' ? 'offline' : e && e.tipo === 'clave' ? 'clave' : 'error';
        E.error = (e && e.message) || 'Error';
        await contar();
      } finally {
        E.corriendo = null; avisar();
        if (E.otra) { E.otra = false; programar(50); }
      }
      return info();
    })();
    return E.corriendo;
  }

  /* ---------- vincular / desvincular ---------- */
  async function probar(url, token) {
    const cfg = { url: normalizarURL(url), token: String(token || '').trim() };
    if (!cfg.url) throw new FalloSync('url', 'Falta la dirección');
    await pedir({ url: cfg.url }, 'GET', '/api/ping');
    if (!cfg.token) throw new FalloSync('clave', 'Falta la clave');
    return await pedir(cfg, 'GET', '/api/estado');
  }
  // modo: 'juntar' (gana lo más reciente) o 'alpha' (en lo que coincida, se queda lo de alpha)
  async function vincular(url, token, modo) {
    await E.listo;
    const cfg = { url: normalizarURL(url), token: String(token || '').trim() };
    await pedir(cfg, 'GET', '/api/estado');
    E.cfg = cfg; await mset('cfg', cfg);
    for (const a of E.adaptadores) if (a.antesDeVincular) { try { await a.antesDeVincular(); } catch (e) { } }
    // Red de seguridad: los apartados (kv) se sustituyen enteros si alpha gana. Se guarda
    // aquí lo que había antes de vincular (MDDSync.respaldoVinculacion() lo devuelve).
    try {
      let kv = {};
      for (const a of E.adaptadores) if (a.respaldo) Object.assign(kv, (await a.respaldo()) || {});
      if (Object.keys(kv).length) await mset('respaldoVinculacion', { fecha: Date.now(), kv });
    } catch (e) { console.warn('respaldo', e); }
    await op('pend', 'readwrite', s => s.clear());
    const keys = (await op('meta', 'readonly', s => s.getAllKeys())) || [];
    for (const k of keys) if (String(k).startsWith('cursor:') || String(k).startsWith('legado:')) await mdel(k);
    E.estado = 'sync'; avisar();
    E.vistos = new Map();
    try {
      await recoger(modo === 'alpha');
      // Migración inicial: todo lo de aquí que alpha no tenga o que sea más nuevo
      const vers = new Map((await vall()).map(v => [K(v.c, v.id), v]));
      for (const a of E.adaptadores) for (const c of a.colecciones) {
        const ids = new Set((await a.listar(c)).map(String));
        for (const v of vers.values()) if (v.c === c && v.del) ids.add(v.id);
        for (const id of ids) {
          const k = K(c, id);
          if (a.rastrear && !a.rastrear(c, id, false)) continue;
          let v = vers.get(k);
          if (!v) { v = { c, id, u: 1, d: E.dev, del: false }; await vput(v); }   // sin fecha conocida: la más antigua posible
          if (!v.del && !ids.has(id)) continue;
          const r = E.vistos.get(k);
          if (r && !masNuevo(v.u, v.d, r.updatedAt, r.deviceId)) continue;
          if (!r && v.del) continue;
          await pput({ c, id, u: v.u });
        }
      }
    } finally { E.vistos = null; }
    await contar();
    return sincronizar();
  }
  async function desvincular() {
    await E.listo;
    E.cfg = null; await mdel('cfg');
    await op('pend', 'readwrite', s => s.clear());
    const keys = (await op('meta', 'readonly', s => s.getAllKeys())) || [];
    for (const k of keys) if (String(k).startsWith('cursor:')) await mdel(k);
    E.npend = 0; E.estado = 'off'; E.error = ''; avisar();
  }
  // Vuelve a bajar desde cero unas colecciones (por ejemplo tras "Borrar todo" en Trabajo)
  async function reiniciar(cols) {
    await E.listo;
    await enCola(async () => {
      const vs = (await vall()).filter(v => cols.includes(v.c));
      await op('ver', 'readwrite', s => { for (const v of vs) s.delete(K(v.c, v.id)); });
      const ps = (await pall()).filter(p => cols.includes(p.c));
      await op('pend', 'readwrite', s => { for (const p of ps) s.delete(K(p.c, p.id)); });
      const keys = (await op('meta', 'readonly', s => s.getAllKeys())) || [];
      for (const k of keys) if (String(k).startsWith('cursor:')) await mdel(k);
    });
  }

  /* ---------- arranque ---------- */
  function iniciar() {
    if (E.listo) return E.listo;
    E.listo = (async () => {
      E.db = await abrir();
      if (!E.db) return;
      let dev = await mget('deviceId').catch(() => null);
      if (!dev) {
        const r = crypto.getRandomValues(new Uint8Array(8));
        dev = 'd' + Array.from(r, b => b.toString(16).padStart(2, '0')).join('');
        await mset('deviceId', dev);
      }
      E.dev = dev;
      E.cfg = (await mget('cfg').catch(() => null)) || null;
      E.ultimo = (await mget('ultimo').catch(() => 0)) || 0;
      E.estado = E.cfg ? 'pend' : 'off';
    })();
    return E.listo;
  }
  function registrar(a) {
    if (!E.adaptadores.includes(a)) E.adaptadores.push(a);
  }
  // Empieza a sincronizar sola (llamar cuando la app ya ha cargado sus datos)
  let enMarcha = false;
  async function arrancar() {
    await iniciar();
    if (enMarcha) return; enMarcha = true;
    await contar().catch(() => { });
    if (E.cfg) { E.estado = 'pend'; avisar(); sincronizar(); }
    document.addEventListener('visibilitychange', () => { if (document.visibilityState === 'visible') sincronizar(); });
    window.addEventListener('online', () => sincronizar());
    window.addEventListener('offline', () => { if (E.cfg) { E.estado = 'offline'; avisar(); } });
    setInterval(() => { if (document.visibilityState === 'visible') sincronizar(); }, CADA);
  }

  /* ---------- adaptador compartido: Trabajo (base "trabajo-cifrado") ----------
     DESACTIVADO: Trabajo no se sincroniza por ahora (SYNC_TRABAJO=false en
     trabajo.html, index.html no lo registra y el servidor ignora "trabajo.*").
     Se manda tal cual: las comparecencias van cifradas y alpha nunca ve su
     contenido. De "meta" solo viaja "vault" (la clave maestra envuelta con tu
     código, que hace falta para abrirlas en otro dispositivo); nunca la clave. */
  const TDB = { con: null, t: null };
  function tdb() {
    clearTimeout(TDB.t); TDB.t = setTimeout(() => { if (TDB.con) { TDB.con.close(); TDB.con = null; } }, 3000);
    if (TDB.con) return Promise.resolve(TDB.con);
    return new Promise((res, rej) => {
      const r = indexedDB.open('trabajo-cifrado', 1);
      r.onupgradeneeded = () => { const d = r.result; d.createObjectStore('meta'); d.createObjectStore('recs', { keyPath: 'id' }); d.createObjectStore('files', { keyPath: 'id' }); };
      r.onsuccess = () => { const d = r.result; d.onversionchange = () => { d.close(); if (TDB.con === d) TDB.con = null; }; TDB.con = d; res(d); };
      r.onerror = () => rej(r.error); r.onblocked = () => rej(new Error('bloqueada'));
    });
  }
  async function ttx(store, mode, fn) {
    const d = await tdb();
    return new Promise((res, rej) => {
      const t = d.transaction(store, mode); const s = t.objectStore(store); let out; const r = fn(s);
      if (r) r.onsuccess = () => { out = r.result; };
      t.oncomplete = () => res(out); t.onerror = () => rej(t.error); t.onabort = () => rej(t.error);
    });
  }
  const bytesIguales = (a, b) => { if (!a || !b) return false; const x = new Uint8Array(a.buffer ? a.buffer : a, a.byteOffset || 0, a.byteLength), y = new Uint8Array(b.buffer ? b.buffer : b, b.byteOffset || 0, b.byteLength); if (x.length !== y.length) return false; for (let i = 0; i < x.length; i++) if (x[i] !== y[i]) return false; return true; };
  const mismoVault = (a, b) => a && b && a.iter === b.iter && bytesIguales(a.salt, b.salt) && bytesIguales(a.iv, b.iv) && bytesIguales(a.wrapped, b.wrapped);
  // ¿Hay comparecencias cifradas creadas en ESTE dispositivo (no recibidas de otro)?
  async function hayCifradosPropios() {
    const vers = new Map((await vall()).map(v => [K(v.c, v.id), v]));
    for (const st of ['recs', 'files']) {
      const filas = (await ttx(st, 'readonly', s => s.getAll())) || [];
      for (const f of filas) {
        if (f.k === 'p') continue;
        const v = vers.get(K('trabajo.' + st, f.id));
        if (!v || v.d === E.dev) return true;
      }
    }
    return false;
  }
  const TRABAJO = {
    nombre: 'trabajo',
    colecciones: ['trabajo.files', 'trabajo.meta', 'trabajo.recs'],
    rastrear(c, id, borrado) { return c !== 'trabajo.meta' || (id === 'vault' && !borrado); },
    async listar(c) {
      const st = c.slice(8);
      if (st === 'meta') return (await ttx('meta', 'readonly', s => s.get('vault'))) ? ['vault'] : [];
      return (await ttx(st, 'readonly', s => s.getAllKeys())) || [];
    },
    async leer(c, id) {
      const st = c.slice(8);
      const v = await ttx(st, 'readonly', s => s.get(id));
      return v == null ? undefined : v;
    },
    async puedeEnviar(c) {
      if (c !== 'trabajo.meta') return true;
      return !(await mget('vaultConflicto'));   // con conflicto, alpha se queda con el suyo
    },
    async aplicar(c, id, datos, borrado) {
      const st = c.slice(8);
      if (st === 'meta') {
        if (id !== 'vault' || borrado || !datos) return false;
        const local = await ttx('meta', 'readonly', s => s.get('vault'));
        if (!local || mismoVault(local, datos) || (local.mkId && datos.mkId && local.mkId === datos.mkId)) {
          await ttx('meta', 'readwrite', s => s.put(datos, 'vault')); await mdel('vaultConflicto'); return true;
        }
        if (!(await hayCifradosPropios())) {
          // aquí no hay nada cifrado propio: se adopta el código de los otros dispositivos
          await ttx('meta', 'readwrite', s => { s.put(datos, 'vault'); s.delete('bio'); });
          await mdel('vaultConflicto'); return true;
        }
        await mset('vaultConflicto', { remoto: codificar(datos), fecha: Date.now() });
        avisar(); return false;
      }
      if (borrado) await ttx(st, 'readwrite', s => s.delete(id));
      else await ttx(st, 'readwrite', s => s.put(datos));
      return true;
    },
    despues: null,
  };
  async function conflictoTrabajo() { await E.listo; const c = await mget('vaultConflicto'); return c ? { remoto: decodificar(c.remoto), fecha: c.fecha } : null; }
  async function resolverConflictoTrabajo() { await E.listo; await mdel('vaultConflicto'); }

  window.MDDSync = {
    iniciar, registrar, arrancar, marcar, marcarTodoBorrado, sincronizar, probar, vincular, desvincular, reiniciar,
    heredarVersion, unaVez,
    async config() { await E.listo; return E.cfg ? { ...E.cfg } : null; },
    async respaldoVinculacion() { await E.listo; return (await mget('respaldoVinculacion')) || null; },
    info, onEstado(f) { E.oyentes.add(f); return () => E.oyentes.delete(f); },
    normalizarURL, codificar, decodificar,
    TRABAJO, conflictoTrabajo, resolverConflictoTrabajo,
    get listo() { return E.listo; },
  };
})();
