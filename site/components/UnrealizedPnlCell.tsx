// A missing wallet value renders an em dash through formatUsd. This includes pending marks,
// no open fills and wallets with no usable marks.
import { formatUsd, signClass, type Numeric } from "@/lib/format";

export function UnrealizedPnlCell({ value }: { value: Numeric }) {
  return <span className={`sign-${signClass(value)}`}>{formatUsd(value, { sign: true })}</span>;
}
