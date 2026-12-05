import { registerOperatorSessionWrites, setOperatorSessionWrites } from '../../src/api.js';

/** Public synthetic identity; these values never authorize a deployed service. */
export const operatorFixtureSession = { session_epoch: '00000000-0000-4000-8000-000000000001' };
/** Successful authenticated tenant and manifest reads share this wire contract. */
export const operatorFixtureSessionHeaders = {
  'x-mtc-operator-session-epoch': operatorFixtureSession.session_epoch,
  'cache-control': 'no-store',
};

/** Explicit UI scope for isolated component contracts, not server authentication. */
export function activateOperatorFixtureSession(sessionKey: string) {
  const owner = {};
  registerOperatorSessionWrites(owner, 'Synthetic operator session is not confirmed');
  setOperatorSessionWrites(owner, sessionKey);
  return () => setOperatorSessionWrites(owner);
}
