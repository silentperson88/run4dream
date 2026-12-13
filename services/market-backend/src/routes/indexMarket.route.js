const express = require("express");
const router = express.Router();
const controller = require("../controllers/indexMarket.controller");

router.get("/", controller.listIndices);
router.get("/:symbol/eod", controller.getIndexEod);
router.post("/sync-eod", controller.syncIndexEod);

module.exports = router;
