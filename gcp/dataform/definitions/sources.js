["trips", "trip_events", "payments", "vehicles", "trip_state"].forEach((name) =>
  declare({ schema: "refined", name })
);
