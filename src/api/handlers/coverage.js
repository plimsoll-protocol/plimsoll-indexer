const coverageService = require('../../services/coverage');

async function getHistory(req, res, next) {
  try {
    const { sac } = req.params;
    const { interval, start, end } = req.query;
    const history = await coverageService.getCoverageHistory(sac, { interval, start, end });
    res.json(history);
  } catch (err) {
    next(err);
  }
}

module.exports = {
  getHistory,
};
