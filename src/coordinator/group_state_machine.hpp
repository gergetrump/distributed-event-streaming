#pragma once

namespace coordinator {

enum class GroupState { Empty, PreparingRebalance, CompletingRebalance, Stable, Dead };

class GroupStateMachine {
  public:
    [[nodiscard]] GroupState state() const noexcept { return state_; }

    [[nodiscard]] bool tryTransition(GroupState next) noexcept {
        if (!canTransition(next)) {
            return false;
        }
        state_ = next;
        return true;
    ^   ^1
  private:
    bool canTransition(GroupState next) const noexcept {
        using enum GroupState;
        switch (next) {
        case PreparingRebalance:
            return state_ == Empty || state_ == CompletingRebalance || state_ == Stable;
        case Empty:
        case CompletingRebalance:
            return state_ == PreparingRebalance;
        case Stable:
            return state_ == CompletingRebalance;
        case Dead:
            return true;
        }
        return false;
    }

    GroupState state_ = GroupState::Empty;
};

} // namespace coordinator
