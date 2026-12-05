/**
 * wal-writer.ts — o app ESCREVE o índice no WAL, não no índice-de-chunks.
 *
 * POR QUE ISSO EXISTE
 * O índice nativo divide os metadados em chunks de 60 arquivos e os publica
 * como N mensagens `teledrive_index`. Um commit reescreve todos os chunks que
 * mudaram: N sendMessage + N deleteMessages + 1 pin. Medido no canal real:
 * 694 arquivos = 20 chunks, e o Telegram limita ~20 mensagens por minuto por
 * canal. Resultado: FLOOD_WAIT de 280s, commit nunca conclui, e os chunks já
 * enviados ficam ÓRFÃOS no canal a cada tentativa.
 *
 * Pior no boot: `IndexQueue.known` começa vazio, então o primeiro commit cai
 * em `sendAllNew` e reenvia TODOS os chunks. Se o app abre e fecha algumas
 * vezes, o canal acumula lixo em progressão.
 *
 * DESENHO (espelha lib/backup/manifest.ts do próprio app)
 *
 *   /_wal/base-<gen>.json.gz        snapshot completo              (raro)
 *   /_wal/j-<gen>-<seq>.ndjson.gz   delta: 1 linha JSON por mudança (frequente)
 *   /_wal/head-<ts>.json            ponteiro { base, journals[] }  (frequente)
 *
 * Cada commit custa 2 uploads pequenos (journal + head) em vez de 2N+1
 * operações. O custo deixa de crescer com o tamanho do índice.
 *
 * TOMBSTONES
 * Remoção não pode ser expressa como ausência (o journal é incremental), então
 * uma linha de deleção vai como {"_del":["id1","id2"]}. O reader aplica em
 * ordem.
 *
 * COMPATIBILIDADE
 * O índice nativo deixa de ser escrito. O app oficial sem patch veria um
 * índice parado no tempo. Para restaurar a compatibilidade bidirecional,
 * ajuste WAL_MIRROR_NATIVE_EVERY para >0: a cada N commits o estado completo
 * é espelhado no índice nativo (custo de um commit estrutural ocasional).
 */
import { uploadFileToTelegram } from "../telegram/uploader";
import { logger } from "../logger";
import type { TeleFile } from "../types";
import { stripWalEntries } from "./walIndex";

/** Pasta reservada. É estado interno do app, nunca conteúdo do usuário. */
const WAL_FOLDER = "/_wal";

/**
 * A cada quantos commits espelhar o estado completo no índice nativo.
 * 0 = nunca (padrão). O índice nativo acima de ~20 chunks estoura a cota do
 * Telegram, então espelhar é caro; ligue só se precisar que o app sem patch
 * continue lendo o índice.
 */
const WAL_MIRROR_NATIVE_EVERY = 0;

/** Quando o número de journals passa disso, compacta num novo base. */
const WAL_MAX_JOURNALS = 20;

interface WalHead {
  v: number;
  base: { nome: string; msgId: number; bytes: number; entradas: number };
  journals: { nome: string; msgId: number; linhas: number }[];
  updatedAt: number;
}

interface WalState {
  gen: number;
  base: { nome: string; msgId: number; bytes: number; entradas: number } | null;
  journals: { nome: string; msgId: number; linhas: number }[];
  /** Estado já publicado — base do próximo delta. */
  publicado: TeleFile[];
  commitsDesdeBase: number;
}

/** Estado por canal, em memória. Perdido no restart → próximo commit reescreve base. */
const estados = new Map<string, WalState>();

function estadoDe(channelId: string): WalState {
  let s = estados.get(channelId);
  if (!s) {
    s = { gen: 0, base: null, journals: [], publicado: [], commitsDesdeBase: 0 };
    estados.set(channelId, s);
  }
  return s;
}

/**
 * Lê o head já publicado no canal para continuar a numeração de geração.
 *
 * Sem isso, `gen` é puramente em memória e cada sessão recomeça em 0 — o que
 * faz o primeiro commit de toda sessão criar outro `base-1.json.gz`, deixando
 * bases órfãs acumulando no canal. O head é a fonte de verdade da numeração.
 */
async function genDoCanal(channelId: string): Promise<number> {
  try {
    const { loadWalHead } = await import("./walIndex");
    const head = await loadWalHead(channelId);
    if (!head?.base?.nome) return 0;
    const m = /^base-(\d+)\.json\.gz$/.exec(head.base.nome);
    return m ? Number(m[1]) : 0;
  } catch {
    return 0; // sem head legível: começa do zero
  }
}

/** Gzip via CompressionStream. */
async function gzip(texto: string): Promise<Uint8Array> {
  if (typeof CompressionStream === "undefined") {
    throw new Error("CompressionStream indisponível neste runtime");
  }
  const src = new Blob([texto]).stream();
  const stream = src.pipeThrough(new CompressionStream("gzip"));
  const ab = await new Response(stream).arrayBuffer();
  return new Uint8Array(ab);
}

/**
 * Publica um objeto do WAL no canal e devolve o messageId.
 * Usa o uploader do próprio app, então herda retry/segmentação/progresso.
 */
async function publicarObjeto(
  channelId: string,
  nome: string,
  bytes: Uint8Array,
): Promise<number> {
  const blob = new Blob([bytes as BlobPart], { type: "application/gzip" });
  const arquivo = new File([blob], nome, { type: "application/gzip" });
  const res = await uploadFileToTelegram(
    channelId,
    nome,
    bytes.byteLength,
    arquivo,
    WAL_FOLDER,
    undefined, // onProgress
    undefined, // onRetry
    false,     // hash
    null,      // thumbBytes
    { allowMultiSegment: false } as any,
  );
  const id = Number((res as any)?.id ?? (res as any)?.message?.id ?? 0);
  if (!id) throw new Error(`[walWriter] upload sem messageId para ${nome}`);
  return id;
}

/** Índice estável de uma entrada: o id interno do app. */
function chave(f: TeleFile): string {
  return String(f?.id ?? `${f?.folderPath}\u0000${f?.name}`);
}

/** Compara dois conjuntos e devolve o delta em linhas de journal. */
function calcularDelta(anterior: TeleFile[], atual: TeleFile[]): string[] {
  const antes = new Map<string, TeleFile>();
  for (const f of anterior) antes.set(chave(f), f);

  const linhas: string[] = [];
  const vistos = new Set<string>();

  for (const f of atual) {
    const k = chave(f);
    vistos.add(k);
    const velho = antes.get(k);
    // Serializa o objeto inteiro quando é novo ou mudou. Comparar JSON é
    // suficiente: são objetos pequenos e o custo é local (nada de rede).
    if (!velho || JSON.stringify(velho) !== JSON.stringify(f)) {
      linhas.push(JSON.stringify(f));
    }
  }

  const removidos: string[] = [];
  for (const k of antes.keys()) if (!vistos.has(k)) removidos.push(k);
  if (removidos.length) linhas.push(JSON.stringify({ _del: removidos }));

  return linhas;
}

/**
 * Publica o estado completo como novo base e zera o journal acumulado.
 * Custo: 1 upload da ordem de dezenas de KB.
 */
async function publicarBase(channelId: string, st: WalState, files: TeleFile[]): Promise<void> {
  const gen = st.gen + 1;
  const nome = `base-${gen}.json.gz`;
  const bytes = await gzip(JSON.stringify(files));
  const msgId = await publicarObjeto(channelId, nome, bytes);

  st.gen = gen;
  st.base = { nome, msgId, bytes: bytes.byteLength, entradas: files.length };
  st.journals = [];
  st.publicado = files.slice();
  st.commitsDesdeBase = 0;

  logger.log(
    `[walWriter] base publicada gen=${gen} entradas=${files.length} bytes=${bytes.byteLength} msg=${msgId}`,
  );
}

/** Publica o head apontando para o base atual + journals em ordem. */
async function publicarHead(channelId: string, st: WalState): Promise<void> {
  if (!st.base) throw new Error("[walWriter] head sem base");
  const head: WalHead = {
    v: 1,
    base: st.base,
    journals: st.journals.slice(),
    updatedAt: Date.now(),
  };
  const nome = `head-${Date.now()}.json`;
  const bytes = await gzip(JSON.stringify(head));
  await publicarObjeto(channelId, nome, bytes);
}

/**
 * Commit do índice via WAL.
 *
 * Contrato: a assinatura casa com `IndexQueue.commitOverride`. Lançar erro
 * devolve o controle ao IndexQueue, que registra INDEX_COMMIT_FAIL e tenta
 * de novo — então uma falha aqui nunca perde dados silenciosamente.
 */
export async function commitToWal(channelId: string, state: TeleFile[]): Promise<void> {
  const files = stripWalEntries(state);
  const st = estadoDe(channelId);

  // Primeiro commit da sessão: continua a numeração a partir do head do
  // canal, para não recriar `base-1` a cada boot.
  if (!st.base) {
    st.gen = await genDoCanal(channelId);
  }

  // Primeiro commit da sessão, ou compactação periódica: base completa.
  const precisaBase = !st.base || st.commitsDesdeBase >= WAL_MAX_JOURNALS;

  if (precisaBase) {
    await publicarBase(channelId, st, files);
    await publicarHead(channelId, st);
    return;
  }

  const linhas = calcularDelta(st.publicado, files);
  if (!linhas.length) {
    // Nada mudou: não escreve nada. Este é o caso comum quando o bootstrap
    // re-salva o mesmo conjunto — antes disso, era um commit estrutural.
    logger.log("[walWriter] sem mudanças — commit ignorado");
    return;
  }

  const seq = st.journals.length + 1;
  const nomeJ = `j-${st.gen}-${String(seq).padStart(6, "0")}.ndjson.gz`;
  const textoJ = linhas.join("\n") + "\n";
  const bytesJ = await gzip(textoJ);

  // publicarObjeto pode lançar → o IndexQueue trata como falha e retenta.
  const msgJ = await publicarObjeto(channelId, nomeJ, bytesJ);

  const mensagens = linhas.filter((l) => !l.includes('"_del"')).length;
  const delecoes = linhas.length - mensagens;

  st.journals.push({ nome: nomeJ, msgId: msgJ, linhas: linhas.length });
  st.publicado = files.slice();
  st.commitsDesdeBase += 1;

  await publicarHead(channelId, st);

  logger.log(
    `[walWriter] journal ${nomeJ} msg=${msgJ} upserts=${mensagens} deletes=${delecoes} bytes=${bytesJ.byteLength}`,
  );

  if (WAL_MIRROR_NATIVE_EVERY > 0 && st.commitsDesdeBase % WAL_MIRROR_NATIVE_EVERY === 0) {
    // Import tardio: evita ciclo indexQueue → walWriter na carga.
    const { commitToNativeIndex } = await import("./indexQueue");
    await commitToNativeIndex(channelId, files);
    logger.log(`[walWriter] espelho no índice nativo (a cada ${WAL_MIRROR_NATIVE_EVERY})`);
  }
}

/**
 * Liga o modo WAL de escrita para o canal.
 * Chamado no bootstrap, antes de qualquer save, para que os próprios saves
 * do bootstrap já não gerem chunks estruturais.
 */
export async function enableWalCommitMode(channelId: string): Promise<void> {
  // Precisa ser SÍNCRONO do ponto de vista de quem chama. A versão anterior
  // fazia `import(...).then(...)` e retornava void: o `saveIndex` do replay
  // rodava ANTES do override ser instalado e caía no índice nativo — era
  // exatamente por isso que os `teledrive_index` continuavam aparecendo.
  //
  // Import tardio só para evitar ciclo na carga do módulo; o `await` garante
  // que o override está ativo quando esta função retorna.
  try {
    const { setCommitOverride } = await import("./indexQueue");
    setCommitOverride(channelId, (state) => commitToWal(channelId, state));
    logger.log("[walWriter] modo WAL de escrita ATIVO");
  } catch (err) {
    logger.warn("[walWriter] não foi possível ativar o modo WAL:", err);
    throw err;
  }
}

/** Reset de estado (logout). */
export function resetWalWriter(channelId?: string): void {
  if (channelId) estados.delete(channelId);
  else estados.clear();
}
