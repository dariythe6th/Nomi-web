export function allocateClientId(used, cursor = 1, max = 99) {
  if (!Number.isInteger(max) || max < 1 || !Number.isInteger(cursor) || cursor < 1 || cursor > max) {
    throw new RangeError('Invalid client ID pool bounds');
  }
  for (let offset = 0; offset < max; offset++) {
    const id = ((cursor - 1 + offset) % max) + 1;
    if (!used.has(id)) return { id, next: id === max ? 1 : id + 1 };
  }
  return { id: null, next: cursor };
}
