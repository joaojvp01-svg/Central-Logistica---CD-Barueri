// API do Portal das Transportadoras — Upstash Redis (mesmas variáveis do /api/espelho).
//
// Fluxo:
//  1) A transportadora monta a ESCALA do dia: para cada motorista, se está disponível e qual rota
//     (nº da roteirização) ele vai fazer. Quando termina, finaliza a escala.
//  2) A logística consulta a escala (ordenada pelo nº da rota), lança placa/motorista na Lincros
//     e gera o espelho.
//  3) Ao gerar o espelho, a Central VINCULA os dados de cada rota (clientes, NFs, peso) ao motorista
//     — pela placa do romaneio, ou pelo nº da rota indicado na escala. A transportadora passa a ver
//     os clientes das rotas, baixar o Excel e consultar o histórico.
//
// Chaves no Redis:
//   portal:transp            hash  id -> { id, nome, ident, token, ativo, criado }
//   portal:tok               hash  token -> id da transportadora
//   portal:mot:<tid>         hash  id do motorista -> cadastro
//   portal:esc:<tid>         hash  AAAA-MM-DD -> escala { status, itens: { idMot: { disp, rota, obs } }, ... }
//   portal:dia:<tid>         hash  AAAA-MM-DD|VET / |VD -> rotas vinculadas pelo espelho
//   portal:cli:<tid>         hash  E:<endereço>|<cidade>  e  N:<nome> -> observação da transportadora sobre o cliente
//
// Transportadora (link secreto):  ?t=<token>&acao=...
// Logística (Central):            ?adm=1&acao=a_...   (+ cabeçalho x-portal-adm se PORTAL_ADMIN_KEY existir na Vercel)

const crypto = require("crypto");
const URL_REDIS = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;

async function redis(cmd) {
  const r = await fetch(URL_REDIS, {
    method: "POST",
    headers: { Authorization: `Bearer ${TOKEN}`, "Content-Type": "application/json" },
    body: JSON.stringify(cmd),
  });
  const j = await r.json();
  if (!r.ok || j.error) throw new Error(j.error || `Upstash ${r.status}`);
  return j.result;
}
const parse = v => { if (v == null) return null; try { return JSON.parse(v); } catch { return v; } };
async function hgetall(k) {
  const plano = (await redis(["HGETALL", k])) || [];
  const o = {};
  for (let i = 0; i < plano.length; i += 2) o[plano[i]] = parse(plano[i + 1]);
  return o;
}
const hget = async (k, c) => parse(await redis(["HGET", k, c]));
const hset = (k, c, v) => redis(["HSET", k, c, JSON.stringify(v)]);
const hdel = (k, c) => redis(["HDEL", k, c]);

function lerCorpo(req) {
  if (req.body && typeof req.body === "object") return req.body;
  try { return JSON.parse(req.body || "{}"); } catch { return {}; }
}
const erro = (status, msg) => Object.assign(new Error(msg), { status });
const novoId = () => crypto.randomBytes(6).toString("hex");
const novoToken = () => crypto.randomBytes(18).toString("base64url");
const okData = d => /^\d{4}-\d{2}-\d{2}$/.test(String(d || ""));
const okCanal = c => c === "VET" || c === "VD";
const agora = () => new Date().toISOString();
const up = v => String(v ?? "").trim().toUpperCase();
const norm = v => up(v).normalize("NFD").replace(/[̀-ͯ]/g, "").replace(/\s+/g, " ");
const placaN = v => up(v).replace(/[^A-Z0-9]/g, "");
// chaves do cliente: pelo endereço (rua + cidade) e pelo nome — a NF não se repete, o cliente sim
const chaveTxt = v => norm(v).replace(/[^A-Z0-9 ]/g, " ").replace(/\b(RUA|R|AVENIDA|AV|ESTRADA|ESTR|ROD|RODOVIA|AL|ALAMEDA|TRAVESSA|TV|PRACA|N|NO|NR)\b/g, " ").replace(/\s+/g, " ").trim();
const chavesCliente = e => [e.endereco ? `E:${chaveTxt(e.endereco)}|${chaveTxt(e.cidade)}` : "", e.cliente ? `N:${chaveTxt(e.cliente)}` : ""].filter(k => k.length > 3);
const rotasDe = v => String(v ?? "").toUpperCase().split(/[^0-9A-Z]+/).map(x => x.replace(/^0+(?=\d)/, "")).filter(Boolean);

const LIMITE_FIORINO = 600;
const CAMPOS_MOT = ["nome", "cpf", "telefone", "placa", "placa2", "tipo_veiculo", "limite_peso", "regiao", "rodizio",
  "operacao", "tag", "obs", "ativo", "rota_fixa"];
function limparMotorista(m, antigo) {
  const o = { ...(antigo || {}) };
  for (const k of CAMPOS_MOT) if (m[k] !== undefined) o[k] = m[k];
  for (const k of ["nome", "placa", "placa2", "tipo_veiculo", "regiao", "rodizio", "tag", "rota_fixa"]) if (o[k] != null) o[k] = up(o[k]);
  o.cpf = String(o.cpf || "").replace(/\D/g, "");
  o.limite_peso = o.limite_peso === "" || o.limite_peso == null ? "" : Number(String(o.limite_peso).replace(",", ".")) || "";
  if (o.limite_peso === 550) o.limite_peso = LIMITE_FIORINO;   // limite antigo da planilha (550 kg) passou a 600 kg
  if (!["VD", "VET", "AMBAS"].includes(o.operacao)) o.operacao = "AMBAS";
  o.ativo = o.ativo !== false;
  o.atualizado = agora();
  return o;
}
function log(o, quem, txt) {
  o.log = o.log || [];
  o.log.push({ em: agora(), quem: String(quem || "").slice(0, 60), txt });
  if (o.log.length > 300) o.log = o.log.slice(-300);
}
function resumoEscala(data, e) {
  const itens = Object.values((e && e.itens) || {});
  return { data, status: (e && e.status) || "aberto", disponiveis: itens.filter(i => i.disp === "S").length,
    indisponiveis: itens.filter(i => i.disp === "N").length, com_rota: itens.filter(i => i.disp !== "N" && rotasDe(i.rota).length).length,
    finalizado_em: (e && e.finalizado_em) || "", finalizado_por: (e && e.finalizado_por) || "" };
}
function resumoDia(d) {
  const rotas = d.rotas || [];
  return { data: d.data, canal: d.canal, rotas: rotas.length, vinculadas: rotas.filter(r => r.mid).length,
    peso: rotas.reduce((s, r) => s + (Number(r.peso) || 0), 0), entregas: rotas.reduce((s, r) => s + (Number(r.qtd) || 0), 0),
    atualizado_em: d.atualizado_em || "" };
}

// Liga cada rota do espelho a um motorista: 1º pela placa do romaneio (placa do cadastro, placa 2
// ou placa do dia na escala); 2º pelo nº da rota indicado na escala; 3º pelo nome do motorista.
function vincular(rota, mots, escala, ident) {
  const itens = (escala && escala.itens) || {};
  const pl = placaN(rota.placa_lincros);
  const ativos = Object.values(mots);
  const porPlaca = pl ? ativos.filter(m => [m.placa, m.placa2].some(p => p && placaN(p) === pl)) : [];
  const num = String(rota.num_orig).replace(/^0+(?=\d)/, "");
  const porRota = ativos.filter(m => (itens[m.id] || {}).disp !== "N" && rotasDe((itens[m.id] || {}).rota).includes(num));
  const nomeLinc = norm(String(rota.motorista_lincros || "").split(" - ").slice(ident && norm(rota.motorista_lincros).startsWith(norm(ident)) ? 1 : 0).join(" - "));
  const porNome = nomeLinc ? ativos.filter(m => norm(m.nome) === nomeLinc) : [];
  let m = null, por = "";
  if (porPlaca.length === 1) { m = porPlaca[0]; por = "placa"; }
  else if (porPlaca.length > 1) { m = porPlaca.find(x => porRota.includes(x)) || porPlaca[0]; por = "placa"; }
  else if (porNome.length === 1) { m = porNome[0]; por = "nome"; }
  else if (porRota.length === 1) { m = porRota[0]; por = "escala"; }
  // divergências entre o romaneio e a escala da transportadora
  const div = [];
  if (porRota.length > 1) div.push(`a escala indica ${porRota.length} motoristas para esta rota (${porRota.map(x => x.nome).join(", ")})`);
  if (m && porRota.length && !porRota.includes(m)) div.push(`na escala a rota ${rota.numero} é de ${porRota.map(x => x.nome).join(", ")}, mas a placa do romaneio é de ${m.nome}`);
  if (m && !porRota.length && escala) div.push(`${m.nome} não tem esta rota indicada na escala`);
  if (m && (itens[m.id] || {}).disp === "N") div.push(`${m.nome} está como indisponível na escala`);
  if (!m && porRota.length === 1 && pl) div.push(`placa ${rota.placa_lincros} no romaneio não é a do motorista da escala (${porRota[0].nome} · ${porRota[0].placa})`);
  if (!m) div.push("motorista não identificado (placa do romaneio não cadastrada no portal)");
  return { m, por, div };
}

module.exports = async (req, res) => {
  res.setHeader("Cache-Control", "no-store");
  if (!URL_REDIS || !TOKEN) return res.status(500).json({ erro: "Upstash não configurado na Vercel" });
  const q = req.query || {};
  const b = req.method === "GET" ? {} : lerCorpo(req);
  const acao0 = String(q.acao || b.acao || "");
  const adm = String(q.adm || b.adm || "") === "1";
  const acao = acao0.replace(/^a_/, "");
  if (acao0.startsWith("a_") && !adm) return res.status(403).json({ erro: "ação da logística" });

  try {
    let tid = null, transp = null;
    const ADMKEY = process.env.PORTAL_ADMIN_KEY;
    if (adm && ADMKEY && String((req.headers && req.headers["x-portal-adm"]) || "") !== ADMKEY)
      return res.status(401).json({ erro: "chave da logística inválida", chave: true });
    if (adm) {
      tid = String(q.tid || b.tid || "");
      if (tid) { transp = await hget("portal:transp", tid); if (!transp) throw erro(404, "transportadora não encontrada"); }
    } else {
      const t = String(q.t || b.t || "");
      if (!t) throw erro(401, "link inválido");
      tid = await hget("portal:tok", t);
      transp = tid ? await hget("portal:transp", tid) : null;
      if (!transp || transp.token !== t || transp.ativo === false) throw erro(401, "link inválido ou desativado");
    }
    const kMot = `portal:mot:${tid}`, kEsc = `portal:esc:${tid}`, kDia = `portal:dia:${tid}`, kCli = `portal:cli:${tid}`;
    const precisaTransp = () => { if (!transp) throw erro(400, "informe a transportadora"); };
    const data = String(q.data || b.data || ""), canal = String(q.canal || b.canal || "");
    const precisaData = () => { if (!okData(data)) throw erro(400, "data inválida"); };
    const quem = String(b.quem || (adm ? "Logística" : transp && transp.nome) || "");

    // ------------------------------------------------ transportadoras (logística)
    if (adm && acao === "transp" && req.method === "GET")
      return res.json(Object.values(await hgetall("portal:transp")).sort((x, y) => x.nome.localeCompare(y.nome)));
    if (adm && acao === "transp" && req.method === "POST") {
      const id = String(b.id || "") || novoId();
      const antigo = (await hget("portal:transp", id)) || null;
      const o = { ...(antigo || { id, criado: agora() }) };
      if (b.nome != null) o.nome = up(b.nome);
      if (b.ident != null) o.ident = up(b.ident);
      if (b.ativo != null) o.ativo = !!b.ativo;
      if (!o.nome) throw erro(400, "nome obrigatório");
      if (!o.ident) o.ident = o.nome;
      if (!o.token || b.novo_token) { if (o.token) await hdel("portal:tok", o.token); o.token = novoToken(); }
      if (o.ativo == null) o.ativo = true;
      await hset("portal:transp", id, o);
      await hset("portal:tok", o.token, id);
      return res.json(o);
    }

    // ------------------------------------------------ sessão
    if (acao === "sessao") {
      precisaTransp();
      const [mots, escs, dias] = await Promise.all([hgetall(kMot), hgetall(kEsc), hgetall(kDia)]);
      // atualiza cadastros que ainda estão com o limite antigo de 550 kg
      for (const m of Object.values(mots)) if (Number(m.limite_peso) === 550) { m.limite_peso = LIMITE_FIORINO; await hset(kMot, m.id, m); }
      return res.json({
        transp: adm ? transp : { id: transp.id, nome: transp.nome, ident: transp.ident },
        motoristas: Object.values(mots).sort((x, y) => String(x.nome).localeCompare(String(y.nome))),
        escalas: Object.entries(escs).map(([d, e]) => resumoEscala(d, e)).sort((x, y) => y.data.localeCompare(x.data)),
        dias: Object.values(dias).map(resumoDia).sort((x, y) => (y.data + y.canal).localeCompare(x.data + x.canal)),
      });
    }

    // ------------------------------------------------ motoristas
    if (acao === "motorista") {
      precisaTransp();
      const m = b.motorista || {};
      const id = String(m.id || "") || novoId();
      const o = limparMotorista(m, await hget(kMot, id)); o.id = id;
      if (!o.nome) throw erro(400, "nome do motorista obrigatório");
      await hset(kMot, id, o);
      return res.json(o);
    }
    if (acao === "motorista_excluir") { precisaTransp(); await hdel(kMot, String(b.id || "")); return res.json({ ok: true }); }
    if (acao === "importar") {
      precisaTransp();
      const atuais = await hgetall(kMot);
      const porCpf = {}, porNome = {};
      for (const m of Object.values(atuais)) { if (m.cpf) porCpf[m.cpf] = m; porNome[up(m.nome)] = m; }
      let novos = 0, atualizados = 0;
      for (const m of (b.motoristas || []).slice(0, 500)) {
        const cpf = String(m.cpf || "").replace(/\D/g, "");
        const ant = (cpf && porCpf[cpf]) || porNome[up(m.nome)];
        if (ant && ant.operacao && m.operacao && ant.operacao !== m.operacao) m.operacao = "AMBAS";
        const o = limparMotorista(m, ant); o.id = ant ? ant.id : novoId();
        if (!o.nome) continue;
        await hset(kMot, o.id, o);
        if (o.cpf) porCpf[o.cpf] = o; porNome[up(o.nome)] = o;
        ant ? atualizados++ : novos++;
      }
      return res.json({ ok: true, novos, atualizados });
    }

    // ------------------------------------------------ escala do dia
    if (acao === "escala" && req.method === "GET") { precisaTransp(); precisaData(); return res.json((await hget(kEsc, data)) || { data, status: "aberto", itens: {} }); }
    if (acao === "escala_item" || acao === "escala_lote") {
      precisaTransp(); precisaData();
      const e = (await hget(kEsc, data)) || { data, status: "aberto", itens: {}, criado_em: agora() };
      if (e.status === "finalizado" && !adm) throw erro(409, "escala finalizada — reabra para alterar");
      const lote = acao === "escala_lote" ? (b.itens || {}) : { [String(b.mid || "")]: b.valores || {} };
      const nomes = await hgetall(kMot);
      for (const [mid, v] of Object.entries(lote)) {
        if (!mid) continue;
        const it = { ...(e.itens[mid] || {}) };
        for (const k of ["disp", "rota", "obs"]) if (v[k] !== undefined) it[k] = k === "disp" ? (["S", "N"].includes(v[k]) ? v[k] : "") : up(v[k]).slice(0, 80);
        if (it.disp === "N") it.rota = "";
        if (Object.values(it).some(x => x)) e.itens[mid] = it; else delete e.itens[mid];
        if (acao === "escala_item") log(e, quem, `${(nomes[mid] || {}).nome || mid}: ${["disp", "rota", "obs"].filter(k => v[k] !== undefined).map(k => `${k === "disp" ? "disponível" : k}=${it[k] || "—"}`).join(", ")}`);
      }
      if (acao === "escala_lote") log(e, quem, `Atualização em lote (${Object.keys(lote).length} motoristas)`);
      e.atualizado_em = agora();
      await hset(kEsc, data, e);
      return res.json(e);
    }
    if (acao === "escala_finalizar" || acao === "escala_reabrir") {
      precisaTransp(); precisaData();
      const e = (await hget(kEsc, data)) || { data, itens: {} };
      if (acao === "escala_finalizar") {
        const mots = await hgetall(kMot);
        // cópia do cadastro de quem roda no dia (histórico não muda se o cadastro mudar depois)
        e.motoristas_dia = {};
        for (const [mid, it] of Object.entries(e.itens)) if (it.disp !== "N" && mots[mid]) {
          const m = mots[mid];
          e.motoristas_dia[mid] = { nome: m.nome, cpf: m.cpf, telefone: m.telefone, placa: m.placa, tipo_veiculo: m.tipo_veiculo, limite_peso: m.limite_peso };
        }
        e.status = "finalizado"; e.finalizado_em = agora(); e.finalizado_por = quem; log(e, quem, "Escala finalizada");
      } else { e.status = "aberto"; log(e, quem, adm ? "Escala reaberta pela logística" : "Escala reaberta"); }
      await hset(kEsc, data, e);
      return res.json(e);
    }

    // ------------------------------------------------ rotas vinculadas (geradas pelo espelho)
    if (acao === "dia" && req.method === "GET") {
      precisaTransp(); precisaData(); if (!okCanal(canal)) throw erro(400, "canal inválido");
      const d = await hget(kDia, `${data}|${canal}`);
      if (d) {
        // junta a observação da transportadora de cada cliente (pelo endereço; se não houver, pelo nome)
        const obs = await hgetall(kCli);
        for (const r of d.rotas || []) for (const e of r.entregas || []) {
          const ks = chavesCliente(e);
          const o = ks.map(k => obs[k]).find(x => x && x.obs);
          e.obs_transp = o ? o.obs : ""; e.obs_transp_info = o ? `${o.quem || ""} · ${String(o.em || "").slice(0, 10).split("-").reverse().join("/")}` : "";
        }
      }
      return res.json(d);
    }
    if (adm && acao === "vincular") {
      precisaTransp(); precisaData(); if (!okCanal(canal)) throw erro(400, "canal inválido");
      const novas = (b.rotas || []).map(r => ({ ...r, num_orig: String(r.num_orig ?? ""), numero: String(r.numero ?? r.num_orig ?? "") })).filter(r => r.num_orig);
      if (!novas.length) throw erro(400, "nenhuma rota");
      const [mots, escala] = await Promise.all([hgetall(kMot), hget(kEsc, data)]);
      const d = (await hget(kDia, `${data}|${canal}`)) || { data, canal, rotas: [], criado_em: agora() };
      const porNum = Object.fromEntries(d.rotas.map(r => [r.num_orig, r]));
      const resultado = [];
      for (const r of novas) {
        const { m, por, div } = vincular(r, mots, escala, transp.ident || transp.nome);
        r.mid = m ? m.id : ""; r.vinc_por = por; r.divergencias = div;
        r.motorista = m ? { nome: m.nome, cpf: m.cpf, telefone: m.telefone, placa: r.placa_lincros || m.placa, tipo_veiculo: m.tipo_veiculo, limite_peso: m.limite_peso } : null;
        r.vinculado_em = agora();
        porNum[r.num_orig] = r;
        resultado.push({ num: r.num_orig, numero: r.numero, motorista: m ? m.nome : "", por, divergencias: div });
      }
      d.rotas = Object.values(porNum).sort((x, y) => String(x.numero).localeCompare(String(y.numero), "pt-BR", { numeric: true }));
      d.atualizado_em = agora();
      await hset(kDia, `${data}|${canal}`, d);
      return res.json({ ok: true, escala_status: escala ? escala.status : "sem escala", resultado });
    }
    if (acao === "cli_obs") {
      precisaTransp();
      const ks = chavesCliente(b);
      if (!ks.length) throw erro(400, "cliente sem nome/endereço");
      const obs = String(b.obs || "").trim().slice(0, 1000);
      for (const k of ks) {
        if (obs) await hset(kCli, k, { obs, quem, em: agora(), cliente: up(b.cliente), endereco: up(b.endereco), cidade: up(b.cidade) });
        else await hdel(kCli, k);
      }
      return res.json({ ok: true, obs, info: obs ? `${quem} · ${agora().slice(0, 10).split("-").reverse().join("/")}` : "" });
    }
    if (adm && acao === "excluir_dia") { precisaTransp(); precisaData(); await hdel(kDia, `${data}|${canal}`); return res.json({ ok: true }); }

    return res.status(400).json({ erro: "ação inválida" });
  } catch (e) {
    return res.status(e.status || 502).json({ erro: String(e.message || e) });
  }
};
