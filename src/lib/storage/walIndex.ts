/**
 * wal-index.ts — leitura do índice WAL publicado no canal.
 *
 * PROBLEMA QUE RESOLVE
 * O índice nativo do TeleDrive vive numa mensagem do Telegram dividida em
 * chunks. Cada save reescreve TODOS os chunks que mudaram: N sendMessage +
 * N deleteMessages + 1 pin. Medido: acima de ~20 chunks (~680 arquivos) isso
 * excede a cota do canal e o save nunca conclui (FLOOD_WAIT de ~280s).
 *
 * Este arquivo lê um índice PARALELO, publicado em /_wal como arquivos comuns:
 *
 *   /_wal/head-<ts>.json            ponteiro { base, journals }   ~200 B
 *   /_wal/base-<gen>.json.gz        snapshot completo            ~60 KB
 *   /_wal/j-<gen>-<seq>.ndjson.gz   delta, 1 linha por arquivo   ~200 B
 *
 * IMPORTANTE — POR QUE /_wal NÃO APARECE NA UI
 * Os objetos do WAL são enviados com a legenda padrão do app
 * (`teledrive_file:{folder:"/_wal"}`), o que faz o orphan scan do bootstrap
 * recriá-los como pastas/arquivos normais do drive. Por isso todo ponto de
 * entrada e saída do store passa por stripWalEntries(): as entradas do WAL
 * servem só para LEITURA, nunca são publicadas de volta no índice nativo.
 */
import { getClient } from "../telegram/client";
import type { TeleFile } from "../types";

/** Pasta reservada do WAL. Tudo nela é invisível para o usuário. */
export const WAL_FOLDER = "/_wal";
const WAL_HEAD_PREFIX = "head-";

/** Verdadeiro se a entrada pertence ao namespace interno do WAL. */
export function isWalPath(folderPath: string | undefined | null): boolean {
  const p = String(folderPath || "");
  return p === WAL_FOLDER || p.startsWith(`${WAL_FOLDER}/`);
}

/** Remove do array qualquer entrada do namespace /_wal. */
export function stripWalEntries<T extends { folderPath?: string }>(files: T[]): T[] {
  if (!Array.isArray(files)) return files;
  if (!files.some((f) => isWalPath(f?.folderPath))) return files;
  return files.filter((f) => !isWalPath(f?.folderPath));
}

export interface WalHead {
  v: number;
  base: { nome: string; msgId: number; bytes: number; entradas: number };
  journals: { nome: string; msgId: number; linhas: number }[];
  updatedAt: number;
}

interface WalDoc {
  msgId: number;
  name: string;
}

/** Baixa bytes de um documento já localizado no canal. */
async function fetchDocBytes(msg: any): Promise<Uint8Array | null> {
  const client = getClient();
  const buf = await client.downloadMedia(msg, {});
  if (!buf) return null;
  return buf instanceof Uint8Array ? buf : new Uint8Array(buf as unknown as ArrayBuffer);
}

/** Descomprime gzip. */
async function gunzip(bytes: Uint8Array): Promise<Uint8Array> {
  if (typeof DecompressionStream === "undefined") {
    throw new Error("DecompressionStream indisponível neste runtime");
  }
  const ds = new DecompressionStream("gzip");
  const stream = new Blob([bytes as BlobPart]).stream().pipeThrough(ds);
  const ab = await new Response(stream).arrayBuffer();
  return new Uint8Array(ab);
}

const dec = new TextDecoder();

/* ─────────────────────────── cache do WAL (B) ─────────────────────────────
 * Sem cache, todo boot baixava base + TODOS os journals e reaplicava 4.767
 * entradas do zero (~60 s). O cache guarda:
 *   - o msgId da base já carregada
 *   - os msgIds dos journals já aplicados
 *   - os TeleFile resultantes (compartilhado com o cache de índice)
 * Assim o boot baixa só o que é novo: 1 base + N journals inéditos.
 *
 * SEGURANÇA: tudo é idempotente (aplicarWal sobrescreve por chave), então um
 * cache defasado no pior caso reaplica um journal — nunca perde dado. Se o
 * msgId da base mudou (consolidação), o cache é descartado inteiro.
 * ---------------------------------------------------------------------- */
const WAL_CACHE_KEY = "teledrive_wal_state_v1";

interface WalCacheState {
  baseMsgId: number;
  journals: string[]; // msgIds já aplicados, como string
  files: TeleFile[];
  savedAt: number;
}

function lerCacheWal(channelId: string): WalCacheState | null {
  if (typeof localStorage === "undefined") return null;
  try {
    const raw = localStorage.getItem(`${WAL_CACHE_KEY}:${channelId}`);
    if (!raw) return null;
    const parsed = JSON.parse(raw) as WalCacheState;
    if (!parsed || !Array.isArray(parsed.files) || !parsed.baseMsgId) return null;
    if (!Array.isArray(parsed.journals)) parsed.journals = [];
    return parsed;
  } catch {
    return null;
  }
}

function gravarCacheWal(channelId: string, st: WalCacheState): void {
  if (typeof localStorage === "undefined") return;
  try {
    localStorage.setItem(`${WAL_CACHE_KEY}:${channelId}`, JSON.stringify(st));
  } catch {
    /* cota cheia: o cache é só otimização, seguir sem ele */
  }
}

export function limparCacheWal(channelId: string): void {
  if (typeof localStorage === "undefined") return;
  try {
    localStorage.removeItem(`${WAL_CACHE_KEY}:${channelId}`);
  } catch {
    /* ignore */
  }
}

/**
 * Decodifica bytes de um objeto do WAL tolerando gzip e texto puro.
 * O writer grava gzip; arquivos publicados por versões anteriores ou pelo
 * headless antigo estão em texto puro. Ambos precisam ser legíveis.
 */
async function decodeTolerante(bytes: Uint8Array): Promise<string> {
  if (bytes.length > 2 && bytes[0] === 0x1f && bytes[1] === 0x8b) {
    return dec.decode(await gunzip(bytes));
  }
  return dec.decode(bytes);
}

/**
 * Varre o canal procurando os objetos do WAL.
 * Retorna o head mais recente e os documentos indexados por nome.
 */
async function scanWalDocs(channelId: string): Promise<{
  head: WalHead | null;
  porNome: Map<string, WalDoc>;
}> {
  const client = getClient();
  const peer = await client.getEntity(channelId);
  const porNome = new Map<string, WalDoc>();
  const heads: WalHead[] = [];

  // BUSCA SERVER-SIDE (A): varrer o canal inteiro custava ~33 s (46 páginas
  // × 100 mensagens) para achar um head que é a mensagem mais recente.
  // A busca do Telegram devolve o head vivo no primeiro resultado em ~84 ms.
  // Fallback: se a busca não achar nada (índice desatualizado, conta sem
  // histórico indexado), varre como antes — mas com teto menor.
  const coletar = (lista: any[]) => {
    for (const m of lista) {
      const doc = m.media?.document;
      if (!doc) continue;
      const name: string | undefined = (doc.attributes || []).find(
        (a: any) => a.fileName
      )?.fileName;
      if (!name) continue;
      if (!(m.message || "").includes(WAL_FOLDER)) continue;
      porNome.set(name, { msgId: m.id, name });
    }
  };

  let achouPorBusca = false;
  try {
    const [headsMsg, baseMsg] = await Promise.all([
      client.getMessages(peer, { search: WAL_HEAD_PREFIX, limit: 10 } as any),
      client.getMessages(peer, { search: "base-", limit: 10 } as any),
    ]);
    const lista = [...((headsMsg as any[]) || []), ...((baseMsg as any[]) || [])];
    if (lista.length) {
      coletar(lista);
      achouPorBusca = porNome.size > 0;
    }
  } catch {
    /* busca indisponível: cai no varredura */
  }

  if (!achouPorBusca) {
    let offsetId = 0;
    for (let page = 0; page < 60; page++) {
      const msgs = await client.getMessages(peer, {
        limit: 100,
        ...(offsetId > 0 ? { offsetId } : {}),
      } as any);
      if (!msgs || msgs.length === 0) break;
      coletar(msgs as any[]);
      const ids = (msgs as any[]).map((m) => Number(m.id)).filter((n) => n > 0);
      const next = Math.min(...ids);
      if (!Number.isFinite(next) || next === offsetId) break;
      offsetId = next;
    }
  }

  // O head é lido só dos candidatos com prefixo — evita baixar base/journal.
  //
  // ATENÇÃO: o head é gravado GZIPADO pelo writer. Um JSON.parse direto nos
  // bytes falha com "incorrect header check" e o catch engolia o erro,
  // deixando `heads` vazio — o que fazia genDoCanal() devolver 0 e todo boot
  // recriar `base-1`. É por isso que bases duplicadas apareciam no canal.
  for (const [name, doc] of porNome) {
    if (!name.startsWith(WAL_HEAD_PREFIX)) continue;
    try {
      const client2 = getClient();
      const peer2 = await client2.getEntity(channelId);
      const msgs = await client2.getMessages(peer2, { ids: [doc.msgId] } as any);
      const m = (msgs as any[])?.[0];
      if (!m) continue;
      const bytes = await fetchDocBytes(m);
      if (!bytes) continue;
      // Tolerante: gzip (writer atual) ou texto puro (arquivos antigos).
      const texto = await decodeTolerante(bytes);
      const parsed = JSON.parse(texto) as WalHead;
      if (parsed?.base?.nome) heads.push(parsed);
    } catch {
      /* head ilegível: ignora este candidato */
    }
  }

  heads.sort((a, b) => (b.updatedAt || 0) - (a.updatedAt || 0));
  return { head: heads[0] ?? null, porNome };
}

/**
 * Devolve apenas o head mais recente publicado no canal (sem baixar base nem
 * journals). Usado pelo writer para continuar a numeração de geração.
 */
export async function loadWalHead(channelId: string): Promise<WalHead | null> {
  try {
    const { head } = await scanWalDocs(channelId);
    return head;
  } catch {
    return null;
  }
}

/**
 * Lê o índice WAL publicado no canal.
 * Devolve a lista completa de TeleFile, ou [] se não houver WAL.
 * Nunca lança: falha de leitura do WAL não pode impedir o boot do app.
 */
export async function loadWalIndex(channelId: string): Promise<TeleFile[]> {
  try {
    const { head, porNome } = await scanWalDocs(channelId);
    if (!head?.base?.nome) return [];

    const cache = lerCacheWal(channelId);
    const baseMsgId = Number(head.base.msgId) || 0;
    const journalsHead = head.journals || [];
    const jaAplicados = new Set(cache?.journals || []);

    // CACHE QUENTE (B): mesma base e nenhum journal novo → devolve o que já
    // está em memória. Custo: 1 busca de head (~84 ms), zero downloads.
    const mesmaBase = !!cache && cache.baseMsgId === baseMsgId;
    const journalsNovos = mesmaBase
      ? journalsHead.filter((j) => !jaAplicados.has(String(j.msgId)))
      : journalsHead;

    if (mesmaBase && journalsNovos.length === 0) {
      return stripWalEntries(cache!.files);
    }

    const files: TeleFile[] = [];

    // 1) base
    if (mesmaBase) {
      // Reaproveita o snapshot: evita rebaixar 154 KB e reparsear 4.767 itens.
      files.push(...cache!.files);
    } else {
      const baseDoc = porNome.get(head.base.nome);
      if (baseDoc) {
        const client = getClient();
        const peer = await client.getEntity(channelId);
        const msgs = await client.getMessages(peer, { ids: [baseDoc.msgId] } as any);
        const m = (msgs as any[])?.[0];
        if (m) {
          const raw = await fetchDocBytes(m);
          if (raw) {
            const json = dec.decode(await gunzip(raw));
            const parsed = JSON.parse(json);
            if (Array.isArray(parsed)) files.push(...parsed);
          }
        }
      }
    }

    // 2) journals — só os inéditos, em ordem
    const aplicados: string[] = mesmaBase ? [...(cache?.journals || [])] : [];
    for (const j of journalsNovos) {
      const doc = porNome.get(j.nome);
      // Se a busca não trouxe o journal por nome, resolve pelo msgId do head.
      const msgId = doc?.msgId ?? Number(j.msgId);
      if (!msgId) continue;
      const client = getClient();
      const peer = await client.getEntity(channelId);
      const msgs = await client.getMessages(peer, { ids: [msgId] } as any);
      const m = (msgs as any[])?.[0];
      if (!m) continue;
      const raw = await fetchDocBytes(m);
      if (!raw) continue;
      const texto = await decodeTolerante(raw);
      for (const linha of texto.split("\n")) {
        if (!linha.trim()) continue;
        let obj: any;
        try {
          obj = JSON.parse(linha);
        } catch {
          continue; // linha corrompida: ignora
        }
        // Linha de deleção: o journal é incremental, então remoção precisa
        // ser explícita. Aplica sobre o que já foi acumulado.
        if (obj && Array.isArray(obj._del)) {
          const mortos = new Set(obj._del.map(String));
          for (let k = files.length - 1; k >= 0; k--) {
            const chave = String(files[k]?.id ?? `${files[k]?.folderPath}\u0000${files[k]?.name}`);
            if (mortos.has(chave)) files.splice(k, 1);
          }
          continue;
        }
        if (obj && typeof obj === "object") files.push(obj as TeleFile);
      }
      aplicados.push(String(msgId));
    }

    // Nada do namespace interno pode escapar para o store.
    const limpos = stripWalEntries(files);

    // Grava o cache (otimização; falha é silenciosa).
    gravarCacheWal(channelId, {
      baseMsgId,
      journals: aplicados,
      files: limpos,
      savedAt: Date.now(),
    });

    return limpos;
  } catch (err) {
    // eslint-disable-next-line no-console
    console.warn("[walIndex] leitura do WAL falhou (não-fatal):", err);
    return [];
  }
}

/**
 * Mescla o WAL no índice nativo.
 * Regra: o nativo vence em conflito de messageId; o WAL só acrescenta o que
 * falta. Preserva a ORDEM do nativo para não reembaralhar os chunks (isso
 * forçaria um commit estrutural no próximo save).
 *
 * Entradas do namespace /_wal são descartadas dos dois lados.
 */
export function mergeWalIndex(nativo: TeleFile[], wal: TeleFile[]): TeleFile[] {
  const atual = stripWalEntries(Array.isArray(nativo) ? nativo : []);
  const fontes = stripWalEntries(Array.isArray(wal) ? wal : []);
  if (!fontes.length) return atual;

  const vistos = new Set<string>();
  for (const f of atual) {
    if (f.messageId) vistos.add(String(f.messageId));
    if (Array.isArray(f.segments)) {
      for (const s of f.segments) vistos.add(String(s.messageId));
    }
    vistos.add(`${f.folderPath}\u0000${f.name}`);
  }

  const extras: TeleFile[] = [];
  for (const f of fontes) {
    if (!f || typeof f !== "object") continue;
    if (f.messageId && vistos.has(String(f.messageId))) continue;
    const chave = `${f.folderPath}\u0000${f.name}`;
    if (vistos.has(chave)) continue;
    vistos.add(chave);
    extras.push(f);
  }

  if (!extras.length) return atual;
  // acrescenta no fim: mantém a ordenação dos chunks existentes
  return [...atual, ...extras];
}
