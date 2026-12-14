import { registerOperatorSessionWrites, setOperatorSessionWrites } from '../../src/api.js';
import { supportedServiceCredentialScopes } from '../../src/operator/serviceCredentialScopes.js';

/** Public synthetic identity; these values never authorize a deployed service. */
export const operatorFixtureSession = { session_epoch: '00000000-0000-4000-8000-000000000001', display_name: 'Synthetic browser operator', authorization_scope: 'global', scopes: [...supportedServiceCredentialScopes], groups: [], roles: null };
export const operatorFixtureSessionHeaders = { 'x-mtc-operator-session-epoch': operatorFixtureSession.session_epoch };

/** Explicit UI scope for isolated component contracts, not server authentication. */
export function activateOperatorFixtureSession(sessionKey: string) {
  const owner = {};
  registerOperatorSessionWrites(owner, 'Synthetic operator session is not confirmed');
  setOperatorSessionWrites(owner, sessionKey);
  return () => setOperatorSessionWrites(owner);
}
