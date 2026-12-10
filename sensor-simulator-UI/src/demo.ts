import { ApiError, parseControl, parseRate } from "./api";
import type {
  Command,
  ControlApi,
  ControlList,
  ControlState,
  RateState,
} from "./types";

const defaultRate = (): RateState => ({
  rate_hz: 1.0,
  min_rate_hz: 0.2,
  max_rate_hz: 10.0,
  updated_at: new Date().toISOString(),
  last_controlled_by: "demo-operator",
  source: "SIMULATOR_CONTROL",
});

const seed = (): ControlState[] =>
  ["degradation", "normal", "critical", "recovery", "normal"].map(
    (scenario, i) => ({
      machine_id: `M-00${i + 1}`,
      stream_state: i === 3 ? "PAUSED" : "RUNNING",
      scenario,
      control_version: 1,
      updated_at: new Date().toISOString(),
      last_controlled_by: "demo-operator",
      source: "SIMULATOR_CONTROL",
    }),
  );
export class DemoControlApi implements ControlApi {
  private machines: ControlState[];
  private rateState: RateState;
  private receipts: Record<string, { command: string; state: ControlState }> =
    {};
  constructor(private readonly storage: Storage) {
    try {
      const previous = JSON.parse(
        storage.getItem("maintai-simulator-demo-v1") ?? "null",
      );
      this.machines = Array.isArray(previous?.machines)
        ? previous.machines.map(parseControl)
        : seed();
      this.rateState = previous?.rate
        ? parseRate(previous.rate)
        : defaultRate();
      this.receipts = previous?.receipts ?? {};
    } catch {
      this.machines = seed();
      this.rateState = defaultRate();
    }
  }
  private wait() {
    return new Promise((resolve) => setTimeout(resolve, 180));
  }
  async list(): Promise<ControlList> {
    await this.wait();
    return {
      items: structuredClone(this.machines),
      as_of: new Date().toISOString(),
    };
  }
  async get(machineId: string) {
    await this.wait();
    const state = this.machines.find((m) => m.machine_id === machineId);
    if (!state)
      throw new ApiError(404, "NOT_FOUND", "Không tìm thấy máy demo.");
    return structuredClone(state);
  }
  async execute(command: Command) {
    await this.wait();
    const identity = JSON.stringify([
      command.machineId,
      command.action,
      command.body,
    ]);
    const receipt = this.receipts[command.id];
    if (receipt) {
      if (receipt.command !== identity)
        throw new ApiError(
          409,
          "IDEMPOTENCY_CONFLICT",
          "Mã lệnh đã được dùng.",
        );
      return structuredClone(receipt.state);
    }
    const previous = this.machines.find(
      (m) => m.machine_id === command.machineId,
    );
    if (!previous)
      throw new ApiError(404, "NOT_FOUND", "Không tìm thấy máy demo.");
    if (previous.control_version !== command.body.expected_control_version)
      throw new ApiError(
        409,
        "CONTROL_VERSION_CONFLICT",
        "Version đã thay đổi.",
      );
    const state: ControlState = {
      ...previous,
      control_version: previous.control_version + 1,
      updated_at: new Date().toISOString(),
    };
    if (command.action === "scenario") state.scenario = command.body.scenario!;
    else state.stream_state = command.action === "pause" ? "PAUSED" : "RUNNING";
    const machines = this.machines.map((m) =>
      m.machine_id === state.machine_id ? state : m,
    );
    const receipts = {
      ...this.receipts,
      [command.id]: { command: identity, state },
    };
    // Demo durability is tab-scoped. No Sensor process or external pipeline is involved.
    this.storage.setItem(
      "maintai-simulator-demo-v1",
      JSON.stringify({ machines, receipts, rate: this.rateState }),
    );
    this.machines = machines;
    this.receipts = receipts;
    return structuredClone(state);
  }
  async getRate(): Promise<RateState> {
    await this.wait();
    return structuredClone(this.rateState);
  }
  async setRate(rateHz: number): Promise<RateState> {
    await this.wait();
    const clamped = Math.max(0.2, Math.min(10.0, Number(rateHz)));
    const next: RateState = {
      ...this.rateState,
      rate_hz: clamped,
      updated_at: new Date().toISOString(),
    };
    this.rateState = next;
    this.storage.setItem(
      "maintai-simulator-demo-v1",
      JSON.stringify({
        machines: this.machines,
        receipts: this.receipts,
        rate: next,
      }),
    );
    return structuredClone(next);
  }
}

export interface Preview {
  seq: number;
  rpm: number;
  torque: number;
  wear: number;
  air: number;
  process: number;
  type: string;
  history: number[];
}
export function nextPreview(
  previous: Preview | undefined,
  machine: ControlState,
): Preview {
  const base: Preview = previous ?? {
    seq: 0,
    rpm: 1520,
    torque: 39,
    wear: 80,
    air: 298.5,
    process: 308.2,
    type: "M",
    history: [1520],
  };
  if (machine.stream_state === "PAUSED") return base;
  const direction =
    machine.scenario === "degradation"
      ? 11
      : machine.scenario === "critical"
        ? 20
        : machine.scenario === "recovery"
          ? -15
          : machine.scenario === "gradual-drift"
            ? 6
            : machine.scenario === "sudden-drift"
              ? 15
              : 0;
  const nextSeq = base.seq + 1;
  const type =
    machine.scenario === "categorical-drift"
      ? nextSeq % 20 === 0
        ? "L"
        : nextSeq % 20 < 4
          ? "M"
          : "H"
      : "M";
  const rpm = Math.max(
    1420,
    Math.min(1980, base.rpm + direction + Math.sin(base.seq * 1.7) * 8),
  );
  return {
    ...base,
    seq: nextSeq,
    rpm: Math.round(rpm),
    torque: +(39 + (rpm - 1520) * 0.055).toFixed(1),
    wear: +(base.wear + 0.1).toFixed(1),
    process: +(308.2 + (rpm - 1520) * 0.008).toFixed(1),
    type,
    history: [...base.history, rpm].slice(-30),
  };
}
