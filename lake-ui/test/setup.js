import { vi } from 'vitest'

// jsdom 没有 ResizeObserver / matchMedia：Element Plus 的 drawer/table 会用到
if (!globalThis.ResizeObserver) {
  globalThis.ResizeObserver = class ResizeObserver {
    observe() {}
    unobserve() {}
    disconnect() {}
  }
}

if (!window.matchMedia) {
  window.matchMedia = vi.fn().mockImplementation((query) => ({
    matches: false,
    media: query,
    onchange: null,
    addListener: vi.fn(),
    removeListener: vi.fn(),
    addEventListener: vi.fn(),
    removeEventListener: vi.fn(),
    dispatchEvent: vi.fn()
  }))
}

if (!window.scrollTo) {
  window.scrollTo = vi.fn()
}

if (!document.execCommand) {
  document.execCommand = vi.fn(() => true)
}
