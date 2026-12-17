import type { Locator, Page } from 'playwright';

/** Fluent renders the keyboard indicator on the control root or its pseudo-elements. */
export async function tabToFormControl(page: Page, control: Locator) {
  const target = await control.elementHandle();
  await page.keyboard.press('Tab');
  await page.waitForFunction(element => {
    if (element !== document.activeElement || !element.matches(':focus-visible')) return false;
    const root = element.closest('.fui-Input, .fui-Select, .fui-Textarea, .fui-Checkbox');
    if (!root) return false;
    return [element, root].some(node => [null, '::before', '::after'].some(pseudo => {
      const style = getComputedStyle(node, pseudo);
      if (pseudo && style.content === 'none') return false;
      if (style.display === 'none' || style.visibility === 'hidden' || Number(style.opacity) === 0) return false;
      if (style.transform !== 'none' && new DOMMatrix(style.transform).a === 0) return false;
      const transparent = 'rgba(0, 0, 0, 0)';
      return (style.outlineStyle !== 'none' && parseFloat(style.outlineWidth) > 0 && style.outlineColor !== transparent)
        || (pseudo && style.borderBottomStyle === 'solid' && parseFloat(style.borderBottomWidth) >= 2 && style.borderBottomColor !== transparent);
    }));
  }, target, { timeout: 3000 });
}
