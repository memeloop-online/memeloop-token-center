import { Button } from '@fluentui/react-components';

interface RowAction {
  id: string;
  label: string;
  disabled?: boolean;
  description?: string;
  onSelect: () => void | Promise<void>;
}

export function RowActions({ actions, disabled }: { actions: RowAction[]; disabled: boolean }) {
  return <>{actions.map(action => <Button key={action.id} type="button" appearance="subtle"
    title={action.description} disabled={disabled || action.disabled}
    onClick={() => void action.onSelect()}>{action.label}</Button>)}</>;
}
