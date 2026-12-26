import axios from 'axios';
import { logger } from '../logger.js';

export async function verifyBlockHeight(indexedLedgerSequence, horizonUrl) {
  try {
    const response = await axios.get(`${horizonUrl}/ledgers/${indexedLedgerSequence}`);
    if (response && response.status === 200) {
      logger.info(`Block height verified: ledger ${indexedLedgerSequence} exists on Horizon.`);
      return true;
    }
    logger.warn(`Block height verification failed: ledger ${indexedLedgerSequence} returned status ${response ? response.status : 'unknown'}`);
    return false;
  } catch (error) {
    logger.error(`Error verifying block height with Horizon for ledger ${indexedLedgerSequence}: ${error.message}`);
    throw error;
  }
}
