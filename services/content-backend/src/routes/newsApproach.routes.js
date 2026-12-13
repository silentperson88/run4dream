const express = require("express");
const router = express.Router();
const controller = require("../controllers/newsApproach.controller");
const validate = require("../middlewares/validateRequest.middleware");
const { authMiddleware } = require("../middlewares/auth.middleware");
const {
  summarizeByNewsIdValidator,
  importantPointsValidator,
} = require("../validator/newsApproach.validator");

router.post(
  "/summarize-by-news-id",
  authMiddleware,
  summarizeByNewsIdValidator,
  validate,
  controller.summarizeByNewsId,
);

router.post(
  "/important-points",
  authMiddleware,
  importantPointsValidator,
  validate,
  controller.importantPoints,
);

module.exports = router;
