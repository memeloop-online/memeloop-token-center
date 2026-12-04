/** Public synthetic identity; these values never authorize a deployed service. */
export const operatorFixtureSession = { session_epoch: '00000000-0000-4000-8000-000000000001' };
export const operatorFixtureSessionHeaders = { 'x-mtc-operator-session-epoch': operatorFixtureSession.session_epoch };
