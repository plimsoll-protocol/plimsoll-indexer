const express = require('express');
const router = express.Router();
const coverageHandler = require('./handlers/coverage');

router.get('/v1/assets/:sac/coverage/history', coverageHandler.getHistory);

module.exports = router;
