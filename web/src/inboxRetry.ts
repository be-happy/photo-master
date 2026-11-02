export function updateInboxItem<T extends { id: string }>(
  items: T[],
  itemId: string,
  update: (item: T) => T,
): T[] {
  return items.map((item) => (item.id === itemId ? update(item) : item));
}
