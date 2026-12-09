export const spatialPalette = [0x63c2b9, 0xe6b760, 0xa398e7, 0x7ba7e8, 0xe48c8c]

export function cellColor(id: string): number {
  let hash = 0
  for (const rune of id) hash = (hash * 31 + rune.charCodeAt(0)) >>> 0
  return spatialPalette[hash % spatialPalette.length]
}
