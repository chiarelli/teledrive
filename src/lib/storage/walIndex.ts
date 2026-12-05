/**
 * wal-index.ts — leitura do índice em WAL publicado no canal.
 *
 * PROBLEMA QUE RESOLVE
 * O índice nativo do TeleDrive vive numa mensagem do Telegram dividida em
 * chunks. Cada save reescreve TODOS os chunks que mudaram: N sendMessage +
 * N deleteMessages + 1 pin. Acima de ~20 chunks (~680 arquivos) isso excede a
 * cota do Telegram (FLOOD_WAIT de ~280s) e o save NUNCA conclui — o custo
 * cresce com N². Resultado: acima de algumas centenas de arquivos, o índice
 * nativo deixa de ser gravável.
 *
 * SOLUÇÃO (compatível: o índice nativo continua existindo)
 * O headless publica um índice paralelo em `/_wal` como arquivos COMUNS:
 *
 *   /_wal/head.json              ponteiro { base, journals }     ~200 B
 *   /_wal/base-<gen>.json.gz     snapshot completo               ~60 KB
 *   /_wal/j-<gen>-<seq>.ndjson.gz  delta (1 linha por arquivo)   ~200 B
 *
 * Cada commit custa 1 upload pequeno em vez de N reescritas de chunk.
 *
 * Este módulo lê esse índice e o MESCLA com o nativo. O nativo vence em
 * conflito de messageId (é o que a UI escreve); o WAL só ADICIONA o que
 * ainda não está no nativo.
 *
 * COMO APLICAR
 * Copie este arquivo para `src/lib/storage/walIndex.ts` e aplique o patch de
 * 2 linhas em `src/lib/telegram/bootstrap.ts` (ver PATCH.md).
 */
import { getClient } from "../telegram/client";
import type { TeleFile } from "../types";

/** Nome do arquivo-ponteiro dentro da pasta do WAL. */
const WAL_FOLDER = "/_wal";
const WAL_HEAD_PREFIX = "head-";

interface WalHead {
  v: number;
  base: { nome: string; msgId: number; bytes: number; entradas: number };
  journals: { nome: string; msgId: number; linhas: number }[];
  updatedAt: number;
}

interface WalDoc {
  msgId: number;
  name: string;
  text: string;
}

/** Baixa bytes de um documento já localizado no canal. */
async function fetchDocBytes(msg: any): Promise<Uint8Array | null> {
  const client = getClient();
  const buf = await client.downloadMedia(msg, {});
  if (!buf) return null;
  return buf instanceof Uint8Array ? buf : new Uint8Array(buf as unknown as ArrayBuffer);
}

/** Descomprime gzip sem depender de APIs de browser (usa DecompressionStream). */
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

  let offsetId = 0;
  for (let page = 0; page < 60; page++) {
    const msgs = await client.getMessages(peer, {
      limit: 100,
      ...(offsetId > 0 ? { offsetId } : {}),
    } as any);
    if (!msgs || msgs.length === 0) break;

    for (const m of msgs as any[]) {
      const doc = m.media?.document;
      if (!doc) continue;
      const name: string | undefined = (doc.attributes || []).find(
        (a: any) => a.fileName
      )?.fileName;
      if (!name) continue;
      const text: string = m.message || "";
      if (!text.includes(WAL_FOLDER)) continue;

      porNome.set(name, { msgId: m.id, name, text });

      if (name.startsWith(WAL_HEAD_PREFIX)) {
        try {
          const bytes = await fetchDocBytes(m);
          if (bytes) heads.push(JSON.parse(dec.decode(bytes)) as WalHead);
        } catch {
          /* head ilegível: ignora este candidato */
        }
      }
    }

    const ids = (msgs as any[]).map((m) => Number(m.id)).filter((n) => n > 0);
    const next = Math.min(...ids);
    if (!Number.isFinite(next) || next === offsetId) break;
    offsetId = next;
  }

  heads.sort((a, b) => (b.updatedAt || 0) - (a.updatedAt || 0));
  return { head: heads[0] ?? null, porNome };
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

    const files: TeleFile[] = [];

    // 1) snapshot base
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

    // 2) journals, em ordem
    for (const j of head.journals || []) {
      const doc = porNome.get(j.nome);
      if (!doc) continue;
      const client = getClient();
      const peer = await client.getEntity(channelId);
      const msgs = await client.getMessages(peer, { ids: [doc.msgId] } as any);
      const m = (msgs as any)?.[0];
      if (!m) continue;
      const raw = await fetchDocBytes(m);
      if (!raw) continue;
      const texto = dec.decode(await gunzip(raw));
      for (const linha of texto.split("\n")) {
        if (!linha.trim()) continue;
        try {
          files.push(JSON.parse(linha) as TeleFile);
        } catch {
          /* linha corrompida: ignora */
        }
      }
    }

    return files;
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
 */
export function mergeWalIndex(nativo: TeleFile[], wal: TeleFile[]): TeleFile[] {
  if (!wal.length) return nativo;

  const vistos = new Set<string>();
  for (const f of nativo) {
    if (f.messageId) vistos.add(String(f.messageId));
    if (Array.isArray(f.segments)) {
      for (const s of f.segments) vistos.add(String(s.messageId));
    }
    vistos.add(`${f.folderPath}\u0000${f.name}`);
  }

  const extras: TeleFile[] = [];
  for (const f of wal) {
    if (!f || typeof f !== "object") continue;
    if (f.messageId && vistos.has(String(f.messageId))) continue;
    const chave = `${f.folderPath}\u0000${f.name}`;
    if (vistos.has(chave)) continue;
    vistos.add(chave);
    extras.push(f);
  }

  if (!extras.length) return nativo;
  // acrescenta no fim: mantém a ordenação dos chunks existentes
  return [...nativo, ...extras];
}
