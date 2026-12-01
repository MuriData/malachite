//! A node that the application starts on a height as an observer neither proposes nor votes
//! there, although it is in the validator set, and still decides the height from the votes it
//! receives.

use arc_malachitebft_core_consensus::{
    process, Effect, Error, Input, Params, ProposedValue, Resumable, Resume, State, ValuePayload,
};
use malachitebft_core_types::{
    NilOrVal, Round, SignedProposal, SignedVote, Timeout, Validity, ValueOrigin,
};
use malachitebft_metrics::Metrics;
use malachitebft_test::utils::validators::make_validators;
use malachitebft_test::{
    Address, Height, Proposal, Signature, TestContext, Validator, ValidatorSet, Value, Vote,
};

const X: u64 = 9999;

/// What the node asked of the application.
#[derive(Default)]
struct Captured {
    value_requests: usize,
    signed: usize,
    decided: bool,
}

fn handle_effect(
    effect: Effect<TestContext>,
    captured: &mut Captured,
) -> Result<Resume<TestContext>, ()> {
    use Effect::*;
    Ok(match effect {
        VerifySignature(_, _, r) => r.resume_with(true),
        VerifyPolkaCertificate(_, _, _, r) => r.resume_with(Ok(())),
        VerifyRoundCertificate(_, _, _, r) => r.resume_with(Ok(())),
        VerifyCommitCertificate(_, _, _, r) => r.resume_with(Ok(())),
        GetValue(_, _, _, r) => {
            captured.value_requests += 1;
            r.resume_with(())
        }
        SignVote(vote, r) => {
            captured.signed += 1;
            r.resume_with(SignedVote::new(vote, Signature::test()))
        }
        SignProposal(proposal, r) => {
            captured.signed += 1;
            r.resume_with(SignedProposal::new(proposal, Signature::test()))
        }
        ExtendVote(_, _, _, _, r) => r.resume_with(None),
        VerifyVoteExtension(_, _, _, _, _, _, r) => r.resume_with(Ok(())),
        WalAppend(_, _, r) => r.resume_with(()),
        Decide(_, _, r) => {
            captured.decided = true;
            r.resume_with(())
        }
        _ => Resume::Continue,
    })
}

fn validators() -> Vec<Validator> {
    make_validators([1, 1, 1, 1])
        .into_iter()
        .map(|(validator, _)| validator)
        .collect()
}

/// The proposer of round 0 at height 1.
fn proposer(validators: &[Validator]) -> Address {
    TestContext::new()
        .select_proposer(
            &ValidatorSet::new(validators.to_vec()),
            Height::new(1),
            Round::new(0),
        )
        .address
}

/// Starts height 1 on a node with `address`, observing it if `observer`, and returns its state,
/// its metrics, which track its steps, and what it asked for as it started.
fn started(
    validators: &[Validator],
    address: Address,
    observer: bool,
) -> (State<TestContext>, Metrics, Captured) {
    let metrics = Metrics::new();
    let mut state = State::new(
        TestContext::new(),
        Height::new(1),
        ValidatorSet::new(validators.to_vec()),
        Params {
            address,
            threshold_params: Default::default(),
            value_payload: ValuePayload::ProposalAndParts,
            enabled: true,
        },
        1000,
        1000,
    );
    let captured = drive(
        &mut state,
        &metrics,
        vec![Input::StartHeight(
            Height::new(1),
            ValidatorSet::new(validators.to_vec()),
            false,
            None,
            Default::default(),
            observer,
        )],
    );
    (state, metrics, captured)
}

fn drive(
    state: &mut State<TestContext>,
    metrics: &Metrics,
    inputs: Vec<Input<TestContext>>,
) -> Captured {
    let mut captured = Captured::default();
    for input in inputs {
        let result: Result<(), Error<TestContext>> = process!(
            input: input,
            state: state,
            metrics: metrics,
            with: effect => handle_effect(effect, &mut captured)
        );
        result.expect("consensus input should process successfully");
    }
    captured
}

/// The round 0 proposal of `X` by `proposer`, and the application's report of it.
fn proposal(proposer: Address) -> Vec<Input<TestContext>> {
    vec![
        Input::Proposal(SignedProposal::new(
            Proposal::new(
                Height::new(1),
                Round::new(0),
                Value::new(X),
                Round::Nil,
                proposer,
            ),
            Signature::test(),
        )),
        Input::ProposedValue(
            ProposedValue {
                height: Height::new(1),
                round: Round::new(0),
                valid_round: Round::Nil,
                proposer,
                value: Value::new(X),
                validity: Validity::Valid,
            },
            ValueOrigin::Consensus,
        ),
    ]
}

/// The round 0 prevotes and precommits for `X` of `voters`.
fn votes(voters: &[Address]) -> Vec<Input<TestContext>> {
    let id = NilOrVal::Val(Value::new(X).id());
    let prevotes = voters
        .iter()
        .map(|voter| Vote::new_prevote(Height::new(1), Round::new(0), id, *voter));
    let precommits = voters
        .iter()
        .map(|voter| Vote::new_precommit(Height::new(1), Round::new(0), id, *voter));
    prevotes
        .chain(precommits)
        .map(|vote| Input::Vote(SignedVote::new(vote, Signature::test())))
        .collect()
}

#[test]
fn an_observing_proposer_neither_asks_for_a_value_nor_votes_nil_on_its_timeout() {
    let validators = validators();
    let proposer = proposer(&validators);

    let (_, _, captured) = started(&validators, proposer, false);
    assert_eq!(
        captured.value_requests, 1,
        "a validating proposer asks for a value"
    );

    let (mut state, metrics, captured) = started(&validators, proposer, true);
    assert_eq!(captured.value_requests, 0);
    let captured = drive(
        &mut state,
        &metrics,
        vec![Input::TimeoutElapsed(Timeout::propose(Round::new(0)))],
    );
    assert_eq!(captured.signed, 0, "an observer signs no nil prevote");
}

#[test]
fn an_observer_decides_from_the_votes_it_receives_without_voting() {
    let validators = validators();
    let proposer = proposer(&validators);
    let observer = validators
        .iter()
        .map(|validator| validator.address)
        .find(|address| *address != proposer)
        .expect("a validator other than the proposer");
    let voters: Vec<Address> = validators
        .iter()
        .map(|validator| validator.address)
        .filter(|address| *address != observer)
        .collect();

    let (mut state, metrics, _) = started(&validators, observer, false);
    let captured = drive(&mut state, &metrics, proposal(proposer));
    assert!(captured.signed > 0, "a validator prevotes the proposal");

    let (mut state, metrics, _) = started(&validators, observer, true);
    let mut inputs = proposal(proposer);
    inputs.extend(votes(&voters));
    let captured = drive(&mut state, &metrics, inputs);
    assert_eq!(captured.signed, 0, "an observer signs no vote");
    assert!(
        captured.decided,
        "an observer decides from the others' votes"
    );
}
