import { describe, it, expect } from "vitest";
import { isWalPath, stripWalEntries, mergeWalIndex } from "../walIndex";

let seqMsg = 0;
const f = (folderPath: string, name = "x.txt", extra: any = {}) =>
  ({
    id: `${folderPath}/${name}`,
    name,
    size: 1,
    mime: "text/plain",
    folderPath,
    // messageId único por fixture: arquivos distintos têm mensagens distintas
    // no Telegram. Fixar em 1 faria o dedupe por messageId colapsar tudo (o
    // que é o comportamento correto do merge, mas não o que se quer testar).
    messageId: ++seqMsg,
    channelId: "c",
    uploadedAt: 0,
    ...extra,
  }) as any;

describe("walIndex: isolamento do namespace /_wal", () => {
  it("reconhece a pasta reservada e seus descendentes", () => {
    expect(isWalPath("/_wal")).toBe(true);
    expect(isWalPath("/_wal/sub")).toBe(true);
    expect(isWalPath("/_walbase")).toBe(false);
    expect(isWalPath("_wal")).toBe(false);
    expect(isWalPath("/PhoneBackup")).toBe(false);
    expect(isWalPath(undefined)).toBe(false);
  });

  it("remove entradas do WAL preservando o resto e a ordem", () => {
    const entrada = [f("/a"), f("/_wal", "base-0.json.gz"), f("/b"), f("/_wal/deep")];
    const saida = stripWalEntries(entrada);
    expect(saida.map((x: any) => x.folderPath)).toEqual(["/a", "/b"]);
  });

  it("não realoca quando não há nada a remover", () => {
    const entrada = [f("/a"), f("/b")];
    expect(stripWalEntries(entrada)).toBe(entrada);
  });

  it("merge descarta /_wal dos dois lados e acrescenta no fim", () => {
    const nativo = [f("/a", "n1"), f("/_wal", "lixo")];
    const wal = [f("/a", "n1"), f("/b", "novo"), f("/_wal", "base")];
    const merged = mergeWalIndex(nativo as any, wal as any);
    expect(merged.map((x: any) => `${x.folderPath}/${x.name}`)).toEqual([
      "/a/n1",
      "/b/novo",
    ]);
  });

  it("nativo vence quando o mesmo id aparece nos dois", () => {
    const nativo = [f("/a", "n1", { id: "compartilhado", size: 10 })];
    const wal = [f("/a", "n1", { id: "compartilhado", size: 99 })];
    const merged = mergeWalIndex(nativo as any, wal as any);
    expect(merged).toHaveLength(1);
    expect(merged[0].size).toBe(10);
  });
});
