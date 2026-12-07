import type { Page } from '@playwright/test'

// The topic list is virtualized (B22): only rows near the viewport are in the
// DOM, so walk the list by scrolling to collect every listed topic name.
export async function allListedTopics(page: Page): Promise<string[]> {
  return page.getByRole('listbox', { name: 'Topics' }).evaluate(async (el) => {
    const seen = new Set<string>()
    const settle = () => new Promise((r) => setTimeout(r, 40))
    el.scrollTop = 0
    await settle()
    for (;;) {
      el.querySelectorAll('[role=option] span.truncate').forEach((s) => seen.add(s.textContent ?? ''))
      if (el.scrollTop + el.clientHeight >= el.scrollHeight - 1) break
      el.scrollTop += Math.max(50, el.clientHeight / 2)
      await settle()
    }
    el.scrollTop = 0
    await settle()
    return [...seen]
  })
}
