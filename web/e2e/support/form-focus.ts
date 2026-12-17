import type { Locator, Page } from 'playwright';

/** Fluent renders the keyboard indicator on the control root, the Checkbox indicator, or their pseudo-elements. */
export async function tabToFormControl(page: Page, control: Locator) {
  const target = await control.elementHandle();
  const selector = '.fui-Input, .fui-Select, .fui-Textarea, .fui-Checkbox';
  const shadows = await target.evaluate((element, selector) => {
    const root = element.closest(selector);
    return [element, root, root?.querySelector('.fui-Checkbox__indicator')].map(node =>
      [null, '::before', '::after'].map(pseudo => node && getComputedStyle(node, pseudo).boxShadow));
  }, selector);
  await page.keyboard.press('Tab');
  try {
    await page.waitForFunction(({ element, selector, shadows }) => {
      if (element !== document.activeElement || !element.matches(':focus-visible')) return false;
      const root = element.closest(selector);
      if (!root) return false;
      const nodes = [element, root, root.querySelector('.fui-Checkbox__indicator')].filter((node): node is Element => node !== null);
      return nodes.some((node, i) => [null, '::before', '::after'].some((pseudo, j) => {
        const style = getComputedStyle(node, pseudo);
        if (pseudo && style.content === 'none') return false;
        if (style.display === 'none' || style.visibility === 'hidden' || Number(style.opacity) === 0) return false;
        if (style.transform !== 'none' && new DOMMatrix(style.transform).a === 0) return false;
        const transparent = 'rgba(0, 0, 0, 0)';
        return (style.outlineStyle !== 'none' && parseFloat(style.outlineWidth) > 0 && style.outlineColor !== transparent)
          || (pseudo && style.borderBottomStyle === 'solid' && parseFloat(style.borderBottomWidth) >= 2 && style.borderBottomColor !== transparent)
          || (style.boxShadow !== shadows[i]?.[j] && style.boxShadow !== 'none' && !style.boxShadow.startsWith(transparent));
      }));
    }, { element: target, selector, shadows }, { timeout: 3000 });
  } catch (error) {
    const actual = await target?.evaluate(element => ({
      target: { tag: element.tagName, id: element.id, class: element.className, focusVisible: element.matches(':focus-visible'), focusMarker: element.hasAttribute('data-fui-focus-visible') },
      active: document.activeElement && { tag: document.activeElement.tagName, id: document.activeElement.id, class: document.activeElement.className },
      rootFocusWithin: !!element.closest('.fui-Input, .fui-Select, .fui-Textarea, .fui-Checkbox')?.hasAttribute('data-fui-focus-within'),
    })).catch(() => undefined);
    throw new Error(`tabToFormControl: no visible keyboard indicator on ${control}: ${JSON.stringify(actual)}`, { cause: error });
  }
}
