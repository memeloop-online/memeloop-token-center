import { runImageContract, verifySafely } from './image-contract.ts';
await verifySafely(() => runImageContract());
